import { Injectable, BadRequestException, ForbiddenException, ConflictException, NotFoundException } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';
import { firstOpenWeek, checkTimes, Times, normalCapacity, isMonday, locked, cutoff, readWeek, normalizeWeek, validateChanges, delta, Week, Assignment, Branch, key } from './work-schedule.logic';
const roles=(u:any)=>[u?.role,...(Array.isArray(u?.roles)?u.roles:[])].map(r=>String(r).toLowerCase().replace(/_/g,'-'));
const idOf=(u:any)=>String(u?.id||u?.sub||'');
const isManager=(r:string)=>['branch-manager','manager'].includes(r.toLowerCase().replace(/_/g,'-'));
const json=(x:unknown)=>JSON.parse(JSON.stringify(x));
const str=(s:unknown,max=200)=>typeof s==='string'?s.trim().slice(0,max):'';
type Person={id:string;name:string;code:string;mainBranchId:string|null;accountId:string|null;fingerprintCode:string|null;isActive:boolean};
type Context={globalSelf:boolean;active:string;allow:(action:string)=>boolean;id:string;admin:boolean;managed:string[];personId:string|null};
@Injectable()
export class WorkScheduleService {
 constructor(private db:PrismaService){}
 private week(raw:unknown){if(!isMonday(raw))throw new BadRequestException('Chọn thứ Hai của tuần.');return raw;}
 private settingKey='work_schedule.global_self.v1';
 async toggle(u:any,enabled:unknown){
  const c=await this.context(u);
  if(!c.admin)throw new ForbiddenException();
  if(typeof enabled!=='boolean')throw new BadRequestException();
  return this.db.$transaction(async tx=>{
   const key=this.settingKey;
   await tx.systemSetting.upsert({where:{key},create:{key,value:enabled},update:{value:enabled}});
   if(!enabled)return {created:0};
   const accounts=await tx.staffUser.findMany({where:{isActive:true},select:{id:true,name:true,branchId:true,code:true}});
   const existing=await tx.workSchedulePerson.findMany({select:{accountId:true,code:true}});
   const linked=new Set(existing.map(p=>p.accountId)),codes=new Set(existing.map(p=>p.code.toUpperCase()));
   const data=accounts.filter(a=>!linked.has(a.id)).map(a=>({accountId:a.id,name:a.name,code:a.code.toUpperCase(),mainBranchId:a.branchId}));
   const fresh=data.filter(p=>!codes.has(p.code)&&!!p.code);
   const created=(await tx.workSchedulePerson.createMany({data:fresh,skipDuplicates:true})).count;
   return {created,skipped:data.length-created};
  });
 }
 async access(u:any){
  try{const c=await this.context(u);return {allowed:c.globalSelf}}
  catch(e){if(e instanceof ForbiddenException)return {allowed:false};throw e}
 }
 private async context(u:any):Promise<Context>{
  const id=idOf(u);if(!id)throw new ForbiddenException();
  const [staff,person,links,setting]=await Promise.all([
   this.db.staffUser.findUnique({where:{id},select:{id:true,isActive:true,branchId:true,role:true,name:true,code:true}}),
   this.db.workSchedulePerson.findUnique({where:{accountId:id},select:{id:true,isActive:true}}),
   this.db.staffBranchRole.findMany({where:{staffId:id},select:{branchId:true,roleCode:true}}),this.db.systemSetting.findUnique({where:{key:this.settingKey}})
  ]);
  if(!staff?.isActive)throw new ForbiddenException('Tài khoản không hoạt động.');
  const rs=roles(u),admin=rs.some(x=>['admin','owner'].includes(x));
  const active=str(u.activeBranchId||staff.branchId);
  // JwtGuard loads fresh branch rows from the session. Never use grants from a different branch.
  const rows=(Array.isArray(u.branchPermissions)?u.branchPermissions:[]).filter((r:any)=>active&&r.branchId===active);
  const grants=new Set<string>(),denials=new Set<string>();
  for(const row of rows){
   for(const k of [...(row.permissionKeys||[]),...(row.extraPermissionKeys||[])])grants.add(k);
   for(const k of row.deniedPermissionKeys||[])denials.add(k);
  }
  const globalSelf=setting?.value===true;
  const defaults=['menu.work_schedule','work_schedule.self','work_schedule.request'];
  const has=(k:string)=>admin||(!denials.has(k)&&(grants.has(k)||grants.has('*')||(globalSelf&&defaults.includes(k))));
  if(!has('menu.work_schedule'))throw new ForbiddenException('Chưa được cấp quyền Lịch làm việc.');
  const allow=(action:string)=>has('work_schedule.'+action);
  const role=links.find(l=>l.branchId===active)?.roleCode??(staff.branchId===active?staff.role:null);
  const managed=active&&allow('approve')&&isManager(String(role||''))?[active]:[];
  let profile=person;
  if(!profile&&globalSelf&&allow('self')&&staff.code){
   await this.db.workSchedulePerson.createMany({data:[{name:staff.name,code:staff.code.toUpperCase(),mainBranchId:staff.branchId,accountId:id}],skipDuplicates:true});
   profile=await this.db.workSchedulePerson.findUnique({where:{accountId:id},select:{id:true,isActive:true}});
  }
  return {globalSelf,id,admin,managed,active,allow,personId:profile?.isActive?profile.id:null};
 }
 private canManage(c:Context,ids:string[]){return c.admin||(ids.length>0&&ids.every(id=>c.managed.includes(id)));}
 private capacityKey='work_schedule.capacity.v1';
 private timeKey='work_schedule.hours.v1:';
 private async branches(db:any,w=firstOpenWeek()):Promise<Branch[]>{
  const effective=firstOpenWeek();
  const list:Branch[]=await db.branch.findMany({select:{id:true,name:true,isActive:true},orderBy:{name:'asc'}});
  const saved=await db.systemSetting.findUnique({where:{key:this.capacityKey}});
  const at=async(date:string)=>(await db.systemSetting.findFirst({where:{key:{startsWith:this.timeKey,lte:this.timeKey+date}},orderBy:{key:'desc'}}))?.value||{};
  const defaults=await at(effective),current=w>=effective?defaults:await at(w);
  return list.map(b=>({...b,effective,times:current[b.id],defaults:defaults[b.id],defaultCapacity:saved?.value?.[b.id]??normalCapacity(b)}));
 }
 async setDefaults(u:any,body:any){
  const c=await this.context(u);
  if(!c.admin)throw new ForbiddenException();
  return this.db.$transaction(async tx=>{
   await tx.$executeRaw`SELECT pg_advisory_xact_lock(1970,2900)`;
   const effective=firstOpenWeek(),list=await this.branches(tx,effective);
   const values=this.normalize({assignments:[],capacities:body?.capacities},list).capacities;
   if(list.some(b=>b.isActive&&!values[b.id]))throw new BadRequestException('Thiếu cấu hình chi nhánh. Tải lại.');
   if(body.times){
    if(body.effective!==effective)throw new ConflictException('Tuần áp dụng đã đổi. Tải lại lịch.');
    const times:Record<string,Times>={};
    for(const b of list){
     if(!b.isActive){if(b.times)times[b.id]=b.times;continue}
     try{times[b.id]=checkTimes(b,body.times[b.id])}catch(e:any){throw new BadRequestException(e.message)}
    }
    const updated=list.map(b=>({...b,times:times[b.id],defaultCapacity:values[b.id]||b.defaultCapacity}));
    const rows=await tx.workScheduleWeek.findMany({where:{weekStart:{gte:effective}},select:{weekStart:true,draft:true,published:true}});
    for(const row of rows){
     const recalc=(raw:any)=>{
      const week=this.normalize(readWeek(raw),updated);
      try{validateChanges({assignments:[],capacities:{}},week,updated)}
      catch(e:any){throw new BadRequestException('Tuần '+row.weekStart+' · '+e.message)}
      return json(week);
     };
     await tx.workScheduleWeek.update({where:{weekStart:row.weekStart},data:{draft:recalc(row.draft),...(row.published?{published:recalc(row.published)}:{}),revision:{increment:1}}});
    }
    const key=this.timeKey+effective,value=json(times);
    await tx.systemSetting.upsert({where:{key},create:{key,value},update:{value}});
   }
   const value=json(Object.fromEntries(list.map(b=>[b.id,values[b.id]||b.defaultCapacity])));
   const key=this.capacityKey;
   await tx.systemSetting.upsert({where:{key},create:{key,value},update:{value}});
   return {ok:true};
  },{timeout:15000});
 }
 private normalize(raw:any,branches:Branch[]):Week{try{return normalizeWeek(raw,branches);}catch(e:any){throw new BadRequestException(e.message);}}
 private validate(old:Week,next:Week,branches:Branch[]){try{validateChanges(old,next,branches);}catch(e:any){throw new BadRequestException(e.message);}}
 private checkRevision(row:any,revision:unknown){if(!Number.isInteger(revision)||revision!==(row?.revision||0))throw new ConflictException('Lịch đã thay đổi. Tải lại trước khi tiếp tục.');}
 private async checkNewPeople(db:any,old:Week,next:Week,branches:Branch[]){
  const {added}=delta(old.assignments,next.assignments);
  const ids=[...new Set(added.map(a=>a.staffId))];
  const people:Person[]=await db.workSchedulePerson.findMany({where:{id:{in:ids},isActive:true}});
  const active=new Set(people.map(p=>p.id)),activeB=new Set(branches.filter(b=>b.isActive).map(b=>b.id));
  if(added.some(a=>!active.has(a.staffId)||!activeB.has(a.branchId)))throw new BadRequestException('Nhân viên hoặc chi nhánh không hoạt động.');
 }
 private async writeWeek(db:any,c:Context,w:string,row:any,next:Week,publish=false){
  const data={draft:json(next),updatedBy:c.id,...(publish?{published:json(next),publishedAt:new Date()}: {})};
  if(!row){try{await db.workScheduleWeek.create({data:{weekStart:w,...data}});}catch(e:any){if(e?.code==='P2002')throw new ConflictException('Lịch vừa được tạo. Tải lại.');throw e;}}
  else {const r=await db.workScheduleWeek.updateMany({where:{weekStart:w,revision:row.revision},data:{...data,revision:{increment:1}}});if(!r.count)throw new ConflictException('Lịch vừa thay đổi. Tải lại.');}
 }
 async get(u:any,raw:unknown){
  const w=this.week(raw),c=await this.context(u);
  const [row,branches,people,attendance]=await Promise.all([
   this.db.workScheduleWeek.findUnique({where:{weekStart:w}}),this.branches(this.db,w),
   this.db.workSchedulePerson.findMany({orderBy:{name:'asc'}}),
   this.db.workScheduleAttendance.findMany({where:{weekStart:w},select:{personId:true,minutes:true}})
  ]);
  const source=readWeek(row?.draft), week=this.normalize(source,branches);
  const allowedAttendance=new Set(people.filter(p=>c.allow("attendance_write")||(p.id===c.personId&&c.allow("attendance_self"))||(!!p.mainBranchId&&p.mainBranchId===c.active&&c.allow("attendance_branch"))).map(p=>p.id));
  const ids=new Set([...week.assignments.map(a=>a.staffId),...attendance.filter(a=>allowedAttendance.has(a.personId)).map(a=>a.personId)]);
  return {globalSelf:c.globalSelf,weekStart:w,revision:row?.revision||0,week,branches:branches.filter(b=>b.isActive||week.assignments.some(a=>a.branchId===b.id)),
   staff:people.filter(p=>p.isActive||ids.has(p.id)||p.id===c.personId).map(p=>({id:p.id,name:p.name,code:p.code,branchId:p.mainBranchId,isActive:p.isActive})),
   attendance:attendance.filter(a=>allowedAttendance.has(a.personId)),canAdmin:c.admin,active:c.active,rights:Object.fromEntries(["self", "request", "edit", "locked", "capacity", "approve", "people", "attendance_self", "attendance_branch", "attendance_write", "publish", "copy", "export"].map(k=>[k,c.allow(k)])),managedBranches:c.managed,myPersonId:c.personId,
   locked:locked(w),lockDate:cutoff(w),publishedAt:row?.publishedAt||null,hasDraft:!!row};
 }
 async save(u:any,raw:unknown,body:any){
  const w=this.week(raw),c=await this.context(u);
  if(body?.publish!==undefined&&typeof body.publish!=='boolean')throw new BadRequestException('Giá trị công bố không hợp lệ.');
  await this.db.$transaction(async tx=>{
   await tx.$executeRaw`SELECT pg_advisory_xact_lock_shared(1970,2900)`;
   await tx.$executeRaw`SELECT pg_advisory_xact_lock(1970,hashtext(${w}::text))`;
   const [row,branches]=await Promise.all([tx.workScheduleWeek.findUnique({where:{weekStart:w}}),this.branches(tx,w)]);
   const old=this.normalize(readWeek(row?.draft),branches);
   let next:Week;
   if(body?.mineOnly===true){
    if(body.timing!==undefined&&body.timing!==JSON.stringify(branches.filter(b=>b.isActive).map(b=>[b.id,b.times||null]).sort()))throw new ConflictException('Giờ ca đã thay đổi. Tải lại lịch.');
    if(!c.personId||!c.allow('self')||locked(w)||body.publish)throw new ForbiddenException('Không thể tự đăng ký tuần này.');
    const mine=(a:Assignment)=>a.staffId===c.personId;
    const current=old.assignments.filter(mine).map(key).sort();
    if(JSON.stringify(current)!==JSON.stringify(body.baseKeys))throw new ConflictException('Ca của bạn đã thay đổi. Bấm Tải lại.');
    const incoming=this.normalize(body.week,branches);
    if(incoming.assignments.some(a=>!mine(a)))throw new ForbiddenException();
    next=this.normalize({capacities:old.capacities,assignments:[...old.assignments.filter(a=>!mine(a)),...incoming.assignments]},branches);
   }else{
    this.checkRevision(row,body?.revision);
    next=this.normalize(body?.week,branches);
   }
   const d=delta(old.assignments,next.assignments),changed=[...d.added,...d.removed],changedBranches=[...new Set(changed.map(a=>a.branchId))];
   const capChanges=[...new Set([...Object.keys(old.capacities),...Object.keys(next.capacities)])].filter(b=>JSON.stringify(old.capacities[b])!==JSON.stringify(next.capacities[b]));
   if(!c.admin&&capChanges.some(id=>id!==c.active||!c.allow('capacity')))throw new ForbiddenException('Không có quyền chỉnh định biên.');
   if(body?.publish===true&&!c.allow('publish'))throw new ForbiddenException('Chưa được cấp quyền công bố.');
   const authorize=()=>{
    for(const a of changed){
     if(c.admin)continue;
     const edit=c.active===a.branchId&&c.allow('edit');
     if(!edit&&!(c.personId===a.staffId&&c.allow('self')))throw new ForbiddenException('Chưa được cấp quyền xếp ca này hoặc chỉ được sửa ca của chính mình.');
     if(locked(w)&&!(edit&&c.allow('locked')))throw new ForbiddenException('Lịch đã khóa. Gửi yêu cầu duyệt.');
    }
   };
   authorize();
   if(!changed.length&&!capChanges.length&&body?.publish!==true)return;
   this.validate(old,next,branches);await this.checkNewPeople(tx,old,next,branches);
   // Recheck at the point of mutation, not just when the page loaded.
   authorize();
   await this.writeWeek(tx,c,w,row,next,body?.publish===true);
  });
  return this.get(u,w);
 }
 async people(u:any){
  const c=await this.context(u);if(!c.allow('people'))throw new ForbiddenException();
  const [people,accounts]=await Promise.all([
   this.db.workSchedulePerson.findMany({orderBy:{name:'asc'}}),
   this.db.staffUser.findMany({where:{isActive:true},select:{id:true,name:true,code:true,branchId:true},orderBy:{name:'asc'}})
  ]);return {people,accounts};
 }
 async person(u:any,body:any,id?:string){
  const c=await this.context(u);if(!c.allow('people'))throw new ForbiddenException();
  const name=str(body?.name,100),code=str(body?.code,40).toUpperCase(),mainBranchId=str(body?.mainBranchId),accountId=str(body?.accountId)||null,fingerprintCode=str(body?.fingerprintCode,80)||null;
  if(!name||!code||!mainBranchId||typeof body?.isActive!=='boolean')throw new BadRequestException('Nhập tên, mã nhân viên, chi nhánh chính và trạng thái.');
  const branch=await this.db.branch.findUnique({where:{id:mainBranchId},select:{isActive:true}});
  if(!branch?.isActive)throw new BadRequestException('Chi nhánh chính không hoạt động.');
  if(accountId&&!await this.db.staffUser.findFirst({where:{id:accountId,isActive:true},select:{id:true}}))throw new BadRequestException('Tài khoản liên kết không hoạt động.');
  const data={name,code,mainBranchId,accountId,fingerprintCode,isActive:body.isActive};
  try{return id?await this.db.workSchedulePerson.update({where:{id},data}):await this.db.workSchedulePerson.create({data});}
  catch(e:any){if(e?.code==='P2002')throw new ConflictException('Mã nhân viên, tài khoản hoặc mã vân tay đã được sử dụng.');if(e?.code==='P2025')throw new NotFoundException('Không tìm thấy nhân viên.');throw e;}
 }
 async requestChange(u:any,raw:unknown,body:any){
  const w=this.week(raw),c=await this.context(u);
  if(!c.allow('request'))throw new ForbiddenException();
  if(!c.personId||!locked(w))throw new BadRequestException('Chỉ gửi yêu cầu cho lịch đã khóa và có tài khoản liên kết.');
  const reason=str(body?.reason,500);if(!reason)throw new BadRequestException('Nhập lý do đổi ca.');
  await this.db.$transaction(async tx=>{
   const [row,branches]=await Promise.all([tx.workScheduleWeek.findUnique({where:{weekStart:w}}),this.branches(tx,w)]);
   this.checkRevision(row,body?.revision);
   const old=this.normalize(readWeek(row?.draft),branches),next=this.normalize(body?.week,branches);
   const d=delta(old.assignments,next.assignments),changes=[...d.added,...d.removed];
   if(!changes.length||changes.some(a=>a.staffId!==c.personId)||JSON.stringify(old.capacities)!==JSON.stringify(next.capacities))throw new ForbiddenException('Chỉ yêu cầu đổi ca của chính mình.');
   this.validate(old,next,branches);await this.checkNewPeople(tx,old,next,branches);
   // The migration also has a partial unique index preventing simultaneous duplicate requests.
   const prev=await tx.workScheduleRequest.findFirst({where:{weekStart:w,requesterId:c.id,status:'PENDING'}});
   if(prev)throw new ConflictException('Đã có yêu cầu đang chờ. Hủy yêu cầu trước nếu cần.');
   try{await tx.workScheduleRequest.create({data:{weekStart:w,personId:c.personId!,requesterId:c.id,baseRevision:row?.revision||0,proposal:json({added:d.added,removed:d.removed}),branchIds:[...new Set(changes.map(a=>a.branchId))],reason}});}catch(e:any){if(e?.code==='P2002')throw new ConflictException('Đã có yêu cầu đang chờ.');throw e;}
  });
  return {ok:true};
 }
 async pendingCount(u:any){
  const c=await this.context(u);
  if(c.admin)return {count:await this.db.workScheduleRequest.count({where:{status:'PENDING',requesterId:{not:c.id}}})};
  if(!c.managed.length)return {count:0};
  const rows=await this.db.workScheduleRequest.findMany({where:{status:'PENDING',requesterId:{not:c.id},branchIds:{hasSome:c.managed}},select:{branchIds:true}});
  return {count:rows.filter(r=>this.canManage(c,r.branchIds)).length};
 }
 async requests(u:any){
  const c=await this.context(u);
  if(!c.admin&&!c.managed.length&&!c.allow('request'))return [];
  const [own,pending]=await Promise.all([
    this.db.workScheduleRequest.findMany({where:{requesterId:c.id},orderBy:{createdAt:'desc'},take:100}),
    c.admin||c.managed.length?this.db.workScheduleRequest.findMany({where:{status:'PENDING',requesterId:{not:c.id},...(c.admin?{}:{branchIds:{hasSome:c.managed}})},orderBy:{createdAt:'desc'}}):Promise.resolve(null)
  ]);
  const visible=c.allow('request')?own.slice():own.slice(0,0);
  if(pending){
   for(const request of pending){
    if(this.canManage(c,request.branchIds))visible.push(request);
   }
  }
  const people=await this.db.workSchedulePerson.findMany({where:{id:{in:[...new Set(visible.map(r=>r.personId))]}},select:{id:true,name:true}});
  const names=new Map(people.map(p=>[p.id,p.name]));
  return visible.map(r=>({id:r.id,weekStart:r.weekStart,personName:names.get(r.personId)||r.personId,proposal:r.proposal,reason:r.reason,status:r.status,createdAt:r.createdAt,canDecide:r.status==='PENDING'&&this.canManage(c,r.branchIds)&&r.requesterId!==c.id,canCancel:r.status==='PENDING'&&r.requesterId===c.id}));
 }
 async decide(u:any,id:string,body:any){
  const c=await this.context(u),action=body?.action;
  if(!['APPROVE','REJECT','CANCEL'].includes(action))throw new BadRequestException('Hành động không hợp lệ.');
  await this.db.$transaction(async tx=>{
   const r=await tx.workScheduleRequest.findUnique({where:{id}});if(!r)throw new NotFoundException();
   if(r.status!=='PENDING')throw new ConflictException('Yêu cầu đã xử lý.');
   if(action==='CANCEL'?(!c.allow('request')||r.requesterId!==c.id):!this.canManage(c,r.branchIds)||r.requesterId===c.id)throw new ForbiddenException('Không có quyền xử lý yêu cầu.');
   const updated=await tx.workScheduleRequest.updateMany({where:{id,status:'PENDING'},data:{status:action==='APPROVE'?'APPROVED':action==='REJECT'?'REJECTED':'CANCELLED',decisionBy:c.id,decisionAt:new Date()}});
   if(!updated.count)throw new ConflictException('Yêu cầu đã xử lý.');
   if(action!=='APPROVE')return;
   const [row,branches,person]=await Promise.all([tx.workScheduleWeek.findUnique({where:{weekStart:r.weekStart}}),this.branches(tx,r.weekStart),tx.workSchedulePerson.findUnique({where:{id:r.personId}})]);
   if(!person?.isActive||person.accountId!==r.requesterId)throw new ConflictException('Nhân viên liên kết đã thay đổi. Từ chối yêu cầu và tạo lại.');
   // Merge only requested delta, never overwrite someone else's unrelated changes.
   const old=this.normalize(readWeek(row?.draft),branches),proposal=r.proposal as unknown as {added:Assignment[];removed:Assignment[]};
   const removeKeys=new Set(proposal.removed.map(key));
   if(proposal.removed.some(a=>!old.assignments.some(x=>key(a)===key(x)))||proposal.added.some(a=>old.assignments.some(x=>key(a)===key(x))))throw new ConflictException('Ca đã thay đổi. Từ chối yêu cầu và tạo lại.');
   const next=this.normalize({...old,assignments:[...old.assignments.filter(a=>!removeKeys.has(key(a))),...proposal.added]},branches);
   this.validate(old,next,branches);await this.checkNewPeople(tx,old,next,branches);
   await this.writeWeek(tx,c,r.weekStart,row,next,false);
  });
  return {ok:true};
 }
 async setAttendance(u:any,raw:unknown,body:any){
  const c=await this.context(u),w=this.week(raw);if(!c.allow('attendance_write'))throw new ForbiddenException('Chỉ Admin hoặc tài khoản được cấp quyền nhập giờ vân tay.');
  if(!Array.isArray(body?.rows)||!body.rows.length||body.rows.length>1000)throw new BadRequestException('Danh sách giờ vân tay không hợp lệ.');
  const people=await this.db.workSchedulePerson.findMany({select:{id:true,code:true,fingerprintCode:true}});
  const byCode=new Map(people.filter(p=>p.fingerprintCode).map(p=>[p.fingerprintCode!,p.id]));
  const byId=new Set(people.map(p=>p.id)),resolved=new Map<string,number|null>();
  for(const r of body.rows){
   if(!r||typeof r!=='object')throw new BadRequestException('Dòng giờ vân tay không hợp lệ.');
   const pid=typeof r?.personId==='string'&&byId.has(r.personId)?r.personId:byCode.get(str(r?.fingerprintCode,80));
   if(!pid||resolved.has(pid)||!(r.minutes===null||Number.isInteger(r.minutes)&&r.minutes>=0&&r.minutes<=10080))throw new BadRequestException('Mã vân tay không khớp, trùng nhân viên hoặc số phút không hợp lệ. Không lưu dòng nào.');
   resolved.set(pid,r.minutes);
  }
  await this.db.$transaction(async tx=>{for(const [personId,minutes] of resolved){if(minutes===null)await tx.workScheduleAttendance.deleteMany({where:{weekStart:w,personId}});else await tx.workScheduleAttendance.upsert({where:{weekStart_personId:{weekStart:w,personId}},create:{weekStart:w,personId,minutes,updatedBy:c.id},update:{minutes,updatedBy:c.id}});}});
  return {ok:true,count:resolved.size};
 }
}
