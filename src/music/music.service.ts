import { BadRequestException, ConflictException, ForbiddenException, Injectable, NotFoundException, ServiceUnavailableException } from '@nestjs/common';
import { randomBytes, createHash } from 'node:crypto';
import { PrismaService } from '../prisma/prisma.service';
import { MusicStorage } from './music.storage';
import { actualStatus, LEASE_MS, MusicRule, nextIndex, selectRule, validTime } from './music.logic';

const MAX_BYTES=1024*1024*1024;
const DEVICE_ONLINE_MS=65_000;
const OWN_PLAYLIST='system:own';
const OWN_NAME='Nhạc của tôi';
const SINGLE_PREFIX='system:track:';
const isSystem=(id:string)=>id.startsWith('system:');
const deviceKeyPattern=/^[a-f0-9]{64}$/;
const resetDevice={staffPaused:false,selectedDeviceId:null,deviceHash:null,deviceName:null,leaseId:null,heartbeatAt:null,actualStatus:'OFFLINE',actualRevision:-1,actualTrackId:null,actualPosition:0,lastError:null,revision:{increment:1}} as const;
const sessionIsLive=(session:any,staffId:string,now:Date)=>Boolean(session&&session.staffId===staffId&&!session.revokedAt&&session.expiresAt>now&&session.staff?.isActive&&session.sessionVersion===session.staff.sessionVersion);
const MAX_DURATION=24*60*60;
const MIME:Record<string,string>= {mp3:'audio/mpeg',m4a:'audio/mp4',mp4:'video/mp4',webm:'audio/webm',ogg:'audio/ogg',opus:'audio/ogg',wav:'audio/wav',flac:'audio/flac',aac:'audio/aac'};
const clean=(v:unknown,max=200)=>typeof v==='string'?v.trim().slice(0,max):'';
const digest=(v:string)=>createHash('sha256').update(v).digest('hex');
const integer=(v:unknown,min:number,max:number)=>{if(typeof v!=='number'||!Number.isInteger(v)||v<min||v>max)throw new BadRequestException('Giá trị không hợp lệ.');return v;};
const finite=(v:unknown,min:number,max:number)=>{if(typeof v!=='number'||!Number.isFinite(v)||v<min||v>max)throw new BadRequestException('Giá trị không hợp lệ.');return v;};
const admin=(u:any)=>[u?.role,...(Array.isArray(u?.roles)?u.roles:[])].some(r=>['owner','admin'].includes(String(r).toLowerCase()));
const fields={id:true,title:true,artist:true,genre:true,source:true,license:true,sourceUrl:true,contentType:true,sizeBytes:true,duration:true,status:true,favorite:true,sha256:true,createdAt:true} as const;

@Injectable()
export class MusicService {
  constructor(private db:PrismaService,private storage:MusicStorage){}
  private requireAdmin(u:any){if(!admin(u))throw new ForbiddenException('Chỉ Admin/Owner quản lý âm nhạc.');}
  private authorizeBranch(u:any,id:string,active=false){
    if(admin(u))return;
    if(!Array.isArray(u?.branchIds)||!u.branchIds.includes(id)||(active&&u.activeBranchId!==id))throw new ForbiddenException('Không có quyền tại chi nhánh này.');
  }
  private async branch(id:string){
    const b=await this.db.branch.findUnique({where:{id},select:{id:true,name:true,isActive:true}});
    if(!b?.isActive)throw new NotFoundException('Chi nhánh không hoạt động.');
    return b;
  }
  private async store(id:string) {
    await this.branch(id);
    return this.db.musicStore.upsert({where:{branchId:id},create:{branchId:id},update:{}});
  }
  async status(u:any,all=false){
    const isAdmin=admin(u);
    const branches=await this.db.branch.findMany({where:{isActive:true,...(!isAdmin?{id:{in:Array.isArray(u?.branchIds)?u.branchIds:[]}}:{})},select:{id:true,name:true,musicStore:true},orderBy:{name:'asc'}});
    const pids=new Set<string>(),tids=new Set<string>();
    for(const b of branches){const s=b.musicStore; if(s?.effectivePlaylistId)pids.add(s.effectivePlaylistId); if(s?.manualPlaylistId)pids.add(s.manualPlaylistId); if(s?.actualTrackId)tids.add(s.actualTrackId);}
    const [pls,ts]=await Promise.all([this.db.musicPlaylist.findMany({where:{id:{in:[...pids]}},select:{id:true,name:true}}),this.db.musicTrack.findMany({where:{id:{in:[...tids]}},select:{id:true,title:true,artist:true,duration:true}})]);
    const pm=new Map(pls.map(p=>[p.id,p.name]));
    if(!pm.has(OWN_PLAYLIST))pm.set(OWN_PLAYLIST,OWN_NAME);
    for(const id of pids)if(id.startsWith(SINGLE_PREFIX))pm.set(id,'Phát một bài');
    const tm=new Map(ts.map(t=>[t.id,t]));
    return branches.filter(b=>(isAdmin&&all)||b.musicStore?.enabled).map(b=>{
      const s=b.musicStore;
      const status=s?actualStatus(s):'DISABLED';
      const actualTrack=s?.actualTrackId?tm.get(s.actualTrackId)||null:null;
      const requestedPlaylistId=s?.mode==='MANUAL'?s.manualPlaylistId:s?.effectivePlaylistId;
      return {branchId:b.id,branchName:b.name,enabled:!!s?.enabled,paired:!!s?.deviceHash,deviceName:s?.deviceName||null,selectedDeviceId:s?.selectedDeviceId||null,
        status,playlistId:requestedPlaylistId||null,playlistName:pm.get(requestedPlaylistId||'')||null,
        track:actualTrack,position:s?.actualPosition||0,volume:s?.volume??55,mode:s?.mode||'MANUAL',manualPlaylistId:s?.manualPlaylistId||null,
        desiredPlaying:!!s?.desiredPlaying,manualPlaying:s?.manualPlaying??true,staffPaused:s?.staffPaused??false,...(isAdmin?{staffPlaylistIds:s?.staffPlaylistIds||[]}:{}),schedule:s?.schedule||[],heartbeatAt:s?.heartbeatAt||null,lastError:s?.lastError||null,revision:s?.revision||0};
    });
  }
  async library(u:any,q:any,source:any,offset:any,limit:any){
    this.requireAdmin(u);
    const search=clean(q,120),src=clean(source,20);
    const where={status:{in:['READY','HIDDEN']},...(src&&['OWN','COLLECTION'].includes(src)?{source:src}:{}),...(search?{OR:[{title:{contains:search,mode:'insensitive' as const}},{artist:{contains:search,mode:'insensitive' as const}},{genre:{contains:search,mode:'insensitive' as const}}]}:{})};
    const skip=Math.max(0,Math.min(100000,Number(offset)||0))|0,take=Math.max(1,Math.min(200,Number(limit)||100))|0;
    const [tracks,total,usage]=await Promise.all([this.db.musicTrack.findMany({where,select:fields,orderBy:[{createdAt:'desc'},{id:'asc'}],skip,take}),this.db.musicTrack.count({where}),this.db.musicTrack.aggregate({where:{status:{in:['READY','HIDDEN']}},_sum:{sizeBytes:true},_count:true})]);
    return {tracks,total,bytes:usage._sum.sizeBytes||0,count:usage._count,storageConfigured:this.storage.configured()};
  }
  async initUpload(u:any,b:any){
    this.requireAdmin(u);
    if(!this.storage.configured())throw new ServiceUnavailableException('Chưa cấu hình R2.');
    const title=clean(b?.title),artist=clean(b?.artist),genre=clean(b?.genre,80),license=clean(b?.license,500);
    const ext=clean(b?.extension,10).toLowerCase(),contentType=Object.hasOwn(MIME,ext)?MIME[ext]:undefined;
    if(typeof b?.sizeBytes==="number"&&b.sizeBytes>MAX_BYTES)throw new BadRequestException("File vượt 1 GB.");
    if(typeof b?.duration==="number"&&b.duration>MAX_DURATION)throw new BadRequestException("File nhạc dài quá 24 giờ.");
    const sizeBytes=integer(b?.sizeBytes,1,MAX_BYTES);
    const duration=finite(b?.duration??0,0,MAX_DURATION);
    const sha256=clean(b?.sha256,64).toLowerCase();
    const source=b?.source==='COLLECTION'?'COLLECTION':'OWN';
    if(!title||!contentType||! /^[a-f0-9]{64}$/.test(sha256))throw new BadRequestException('Thiếu tên, định dạng hoặc SHA-256.');
    // Own uploads do not require an attestation or license string. Store absent metadata
    // as an empty string (existing non-null Prisma field), never as a verified license.
    // Keep the curated Collection's provenance requirements unchanged.
    if(source==='COLLECTION'&&(!license||b?.rightsConfirmed!==true))throw new BadRequestException('Thiếu thông tin nguồn của 1970 Collection.');
    let sourceUrl=clean(b?.sourceUrl,1000)||null;
    if(sourceUrl){try{const p=new URL(sourceUrl);if(p.protocol!=='https:'&&p.protocol!=='http:')throw new Error();}catch{throw new BadRequestException('URL nguồn không hợp lệ.');}}
    const existing=await this.db.musicTrack.findUnique({where:{sha256}});
    if(existing){
      if(existing.status==='PENDING'){
        if(existing.sizeBytes!==sizeBytes||existing.contentType!==contentType)throw new ConflictException('File trùng hash nhưng metadata khác.');
        return {id:existing.id,duplicate:false,url:await this.storage.upload(existing.objectKey,contentType,sizeBytes),contentType};
      }
      return {id:existing.id,duplicate:true,status:existing.status};
    }
    const key='incoming/'+randomBytes(20).toString('hex')+'.'+ext;
    let track;
    try{track=await this.db.musicTrack.create({data:{title,artist,genre,license,sourceUrl,source,objectKey:key,contentType,sizeBytes,duration,sha256}});}
    catch(e:any){if(e?.code==='P2002')throw new ConflictException('File đã được nhập. Thử lại.');throw e;}
    return {id:track.id,duplicate:false,url:await this.storage.upload(key,contentType,sizeBytes),contentType};
  }
  async completeUpload(u:any,id:string){
    this.requireAdmin(u);
    const t=await this.db.musicTrack.findUnique({where:{id}});
    if(!t)throw new NotFoundException('Không tìm thấy bản nhạc.');
    if(t.status!=='PENDING')return {id:t.id,status:t.status};
    let h;
    try{h=await this.storage.head(t.objectKey);}catch{throw new BadRequestException('File chưa được upload hoàn tất lên R2.');}
    if(h.ContentLength!==t.sizeBytes||h.ContentType!==t.contentType)throw new BadRequestException('File không đúng dung lượng hoặc định dạng đã khai báo.');
    const finalKey=t.objectKey.replace(/^incoming\//,'tracks/');
    // Different key prevents reusing a still-valid PUT URL to overwrite published music.
    await this.storage.promote(t.objectKey,finalKey,h.ETag);
    const result=await this.db.musicTrack.updateMany({where:{id,status:'PENDING',objectKey:t.objectKey},data:{status:'READY',objectKey:finalKey}});
    if(result.count)await this.storage.remove(t.objectKey).catch(()=>undefined);
    return {id,status:'READY'};
  }
  async editTrack(u:any,id:string,b:any){
    this.requireAdmin(u);const t=await this.db.musicTrack.findUnique({where:{id}});
    if(!t||t.status==='PENDING')throw new NotFoundException();
    const data:any={};
    for(const k of ['title','artist','genre','license'] as const)if(b?.[k]!==undefined){data[k]=clean(b[k],k==='license'?500:200);if((k==='title'||k==='license')&&!data[k])throw new BadRequestException('Không được để trống.');}
    if(typeof b?.favorite==='boolean')data.favorite=b.favorite;
    if(b?.status==='READY'||b?.status==='HIDDEN')data.status=b.status;
    return this.db.musicTrack.update({where:{id},data,select:fields});
  }
  async preview(u:any,id:string){
    this.requireAdmin(u);const t=await this.db.musicTrack.findUnique({where:{id}});
    if(!t||t.status!=='READY')throw new NotFoundException('Bài hát chưa sẵn sàng.');
    return {url:await this.storage.play(t.objectKey,t.duration)};
  }
  async playlists(u:any){
    this.requireAdmin(u);
    const [saved,own]=await Promise.all([
      this.db.musicPlaylist.findMany({orderBy:{name:'asc'},include:{items:{orderBy:{position:'asc'},include:{track:{select:fields}}}}}),
      this.db.musicTrack.findMany({where:{source:'OWN',status:'READY'},orderBy:[{createdAt:'asc'},{id:'asc'}],select:fields})
    ]);
    // Smart playlist is derived from the library, not a duplicate of the audio
    // files or a snapshot that requires backfill. Stable ID works in schedules.
    const ownMeta=saved.find(p=>p.id===OWN_PLAYLIST);
    return [{id:OWN_PLAYLIST,name:ownMeta?.name||OWN_NAME,description:'Tự động cập nhật nhạc riêng đã tải lên',shuffle:true,kind:'OWN',items:own.map((track,position)=>({id:OWN_PLAYLIST+':'+track.id,trackId:track.id,position,track}))},...saved.filter(p=>p.id!==OWN_PLAYLIST)];
  }
  async savePlaylist(u:any,b:any,id?:string){
    this.requireAdmin(u);
    // A name-only PATCH changes metadata only. In particular, do not recreate
    // playlist items, touch MusicStore revisions, or restart active playback.
    if(id&&b&&Object.keys(b).length===1&&Object.hasOwn(b,'name')){
      const name=typeof b.name==='string'?b.name.trim():'';
      if(!name||name.length>100)throw new BadRequestException('Tên playlist phải từ 1 đến 100 ký tự.');
      if(isSystem(id)&&id!==OWN_PLAYLIST)throw new BadRequestException('Không thể đổi tên nguồn phát hệ thống này.');
      try{
        const data={name};
        // Persist only the label of the synthetic OWN playlist. Its ID and
        // automatically derived READY tracks remain unchanged.
        return id===OWN_PLAYLIST
          ?await this.db.musicPlaylist.upsert({where:{id},create:{id,name,shuffle:true},update:data,select:{id:true,name:true}})
          :await this.db.musicPlaylist.update({where:{id},data,select:{id:true,name:true}});
      }catch(e:any){
        if(e?.code==='P2002')throw new ConflictException('Tên playlist đã tồn tại.');
        if(e?.code==='P2025')throw new NotFoundException('Playlist không tồn tại.');
        throw e;
      }
    }
    if(id&&isSystem(id))throw new BadRequestException('Playlist tự động chỉ cho đổi tên.');
    const name=clean(b?.name,100);
    if(!name||!Array.isArray(b?.trackIds)||b.trackIds.length>2000||b.trackIds.some((x:any)=>typeof x!=='string'))throw new BadRequestException('Playlist không hợp lệ.');
    const ids:string[]=[...new Set<string>(b.trackIds)];
    const n=await this.db.musicTrack.count({where:{id:{in:ids},status:{in:['READY','HIDDEN']}}});
    if(n!==ids.length)throw new BadRequestException('Playlist có bài chưa sẵn sàng.');
    const data={name,description:clean(b?.description,500),shuffle:b?.shuffle===true};
    try{return await this.db.$transaction(async tx=>{
      const p=id?await tx.musicPlaylist.update({where:{id},data}):await tx.musicPlaylist.create({data});
      if(id)await tx.musicPlaylistItem.deleteMany({where:{playlistId:p.id}});
      if(ids.length)await tx.musicPlaylistItem.createMany({data:ids.map((trackId,position)=>({playlistId:p.id,trackId,position}))});
      return p;
    });}catch(e:any){if(e?.code==='P2002')throw new ConflictException('Tên playlist đã tồn tại.');throw e;}
  }
  async appendPlaylist(u:any,id:string,b:any){
    this.requireAdmin(u);
    if(isSystem(id)||!Array.isArray(b?.trackIds)||!b.trackIds.length||b.trackIds.length>2000||b.trackIds.some((x:any)=>typeof x!=='string'||!x))throw new BadRequestException('Chọn playlist và bài hát hợp lệ.');
    const ids=[...new Set<string>(b.trackIds)];
    for(let attempt=0;attempt<3;attempt++){
      try{return await this.db.$transaction(async tx=>{
        const p=await tx.musicPlaylist.findUnique({where:{id},include:{items:{select:{trackId:true,position:true}}}});
        if(!p)throw new NotFoundException('Playlist không tồn tại.');
        if(await tx.musicTrack.count({where:{id:{in:ids},status:{in:['READY','HIDDEN']}}})!==ids.length)throw new BadRequestException('Có bài chưa sẵn sàng.');
        const present=new Set(p.items.map(i=>i.trackId));
        const additions=ids.filter(t=>!present.has(t));
        if(p.items.length+additions.length>2000)throw new BadRequestException('Playlist tối đa 2000 bài.');
        const start=p.items.reduce((n,i)=>Math.max(n,i.position+1),0);
        // Updating the parent serializes appends with other edits.
        if(additions.length){
          await tx.musicPlaylist.update({where:{id},data:{updatedAt:new Date()}});
          await tx.musicPlaylistItem.createMany({data:additions.map((trackId,i)=>({playlistId:id,trackId,position:start+i}))});
        }
        return {added:additions.length};
      },{isolationLevel:'Serializable'});}catch(e:any){if(e?.code!=='P2034'&&e?.code!=='P2002')throw e;if(attempt===2)throw new ConflictException('Playlist vừa thay đổi, thử lại.');}
    }
  }
  async playAtBranches(u:any,b:any){
    this.requireAdmin(u);
    if(!Array.isArray(b?.branchIds)||!b.branchIds.length||b.branchIds.length>100||b.branchIds.some((id:any)=>typeof id!=='string'||!id||id.length>200))throw new BadRequestException('Chọn chi nhánh.');
    if(b?.kind!=='TRACK'&&b?.kind!=='PLAYLIST')throw new BadRequestException('Chọn bài hát hoặc playlist.');
    const id=clean(b.id,200);
    if(!id||(isSystem(id)&&id!==OWN_PLAYLIST)||(b.kind==='TRACK'&&isSystem(id)))throw new BadRequestException('Nguồn phát không hợp lệ.');
    const pid=b.kind==='TRACK'?SINGLE_PREFIX+id:id;
    if(!(await this.queue(pid)).items.length)throw new BadRequestException('Không có bài sẵn sàng để phát.');
    const results:{branchId:string;ok:boolean;message?:string}[]=[];
    for(const branchId of new Set<string>(b.branchIds)){
      try{
        await this.db.$transaction(async tx=>{
          const s=await tx.musicStore.findUnique({where:{branchId},include:{branch:{select:{isActive:true}},selectedDevice:true}});
          const d=s?.selectedDevice;
          if(!s?.branch.isActive||!d||d.branchId!==branchId||s.deviceHash!==d.secretHash)throw new ConflictException('Chưa chọn máy phát cho chi nhánh.');
          const now=new Date();
          const session=await tx.staffSession.findUnique({where:{id:d.sessionId},select:{staffId:true,revokedAt:true,expiresAt:true,sessionVersion:true,staff:{select:{isActive:true,sessionVersion:true}}}});
          if(now.getTime()-d.lastSeenAt.getTime()>DEVICE_ONLINE_MS||!sessionIsLive(session,d.staffId,now))throw new ConflictException('Máy phát đang offline.');
          if(!s.enabled&&b.enableDisabled!==true)throw new ConflictException('Chi nhánh đang tắt nhạc.');
          // Never change the approved device, volume or schedule. Enabling and
          // selecting the source are one DB write, no half-applied command.
          await tx.musicStore.update({where:{branchId},data:{enabled:true,mode:'MANUAL',manualPlaylistId:pid,manualPlaying:true,staffPaused:false,pauseUntil:null,cursor:0,lastError:null,revision:{increment:1}}});
        },{isolationLevel:'Serializable'});
        results.push({branchId,ok:true});
      }catch(e:any){
        results.push({branchId,ok:false,message:e?.status===409?e.message:'Không gửi được lệnh. Làm mới và thử lại.'});
      }
    }
    return {results};
  }
  async deletePlaylist(u:any,id:string){
    this.requireAdmin(u);
    if(isSystem(id))throw new BadRequestException('Không xóa playlist tự động.');
    // Keep schedules and branch assignment explicit; no dangling IDs.
    const stores=await this.db.musicStore.findMany({select:{manualPlaylistId:true,effectivePlaylistId:true,schedule:true,staffPlaylistIds:true}});
    if(stores.some(s=>s.manualPlaylistId===id||s.effectivePlaylistId===id||s.staffPlaylistIds.includes(id)||(Array.isArray(s.schedule)&&s.schedule.some((r:any)=>r?.playlistId===id))))throw new ConflictException('Playlist đang được gán cho chi nhánh. Gỡ lịch, playlist đang phát và quyền playlist nhân viên trước.');
    await this.db.musicPlaylist.delete({where:{id}});return {ok:true};
  }
  async configure(u:any,id:string,b:any){
    this.requireAdmin(u);await this.store(id);
    const data:any={revision:{increment:1}};
    if(typeof b?.enabled==='boolean'){data.enabled=b.enabled;if(b.enabled)data.staffPaused=false;}
    if(b?.volume!==undefined)data.volume=integer(b.volume,0,100);
    if(b?.mode==='AUTO'||b?.mode==='MANUAL'){data.mode=b.mode;data.staffPaused=false;}
    if(b?.staffPlaylistIds!==undefined){
      if(!Array.isArray(b.staffPlaylistIds)||b.staffPlaylistIds.length>200||b.staffPlaylistIds.some((pid:any)=>typeof pid!=='string'||!pid||pid.length>200||(isSystem(pid)&&pid!==OWN_PLAYLIST)))throw new BadRequestException('Danh sách playlist nhân viên không hợp lệ.');
      const ids=[...new Set<string>(b.staffPlaylistIds)];
      const saved=ids.filter(pid=>pid!==OWN_PLAYLIST);
      if(saved.length&&await this.db.musicPlaylist.count({where:{id:{in:saved}}})!==saved.length)throw new BadRequestException('Playlist không tồn tại.');
      data.staffPlaylistIds=ids;
    }
    if(b?.manualPlaylistId!==undefined){
      if(b.manualPlaylistId!==null&&clean(b.manualPlaylistId)!==OWN_PLAYLIST&&!(await this.db.musicPlaylist.findUnique({where:{id:clean(b.manualPlaylistId)}})))throw new BadRequestException('Playlist không tồn tại.');
      data.manualPlaylistId=b.manualPlaylistId===null?null:clean(b.manualPlaylistId);data.staffPaused=false;
    }
    if(b?.schedule!==undefined){
      if(!Array.isArray(b.schedule)||b.schedule.length>25)throw new BadRequestException('Lịch phát không hợp lệ.');
      const rules:MusicRule[]=b.schedule.map((r:any)=>{
        if(!validTime(r?.start)||!validTime(r?.end)||r.start>=r.end||!Array.isArray(r.days)||!r.days.length||r.days.some((d:any)=>!Number.isInteger(d)||d<0||d>6)||typeof r.playlistId!=='string')throw new BadRequestException('Lịch phải trong cùng ngày, giờ bắt đầu nhỏ hơn giờ kết thúc.');
        return {days:[...new Set<number>(r.days)],start:r.start,end:r.end,playlistId:r.playlistId};
      });
      for(let i=0;i<rules.length;i++)for(let k=i+1;k<rules.length;k++){const a=rules[i],c=rules[k];if(a.days.some(d=>c.days.includes(d))&&a.start<c.end&&c.start<a.end)throw new BadRequestException('Hai khung giờ bị chồng lấn.');}
      const ids=[...new Set(rules.map(r=>r.playlistId))].filter(pid=>pid!==OWN_PLAYLIST);
      if(await this.db.musicPlaylist.count({where:{id:{in:ids}}})!==ids.length)throw new BadRequestException('Playlist không tồn tại.');
      data.schedule=rules;
    }
    await this.db.musicStore.update({where:{branchId:id},data});
    return {ok:true};
  }

  // Authenticated desktop registration; identity and branch come exclusively
  // from JwtGuard, never from caller-supplied staff/branch fields.
  async deviceHeartbeat(u:any,b:any){
    const id=clean(u?.activeBranchId,200),staffId=clean(u?.id||u?.sub,200),sessionId=clean(u?.sessionId,200);
    const key=clean(b?.deviceKey,64);
    if(!staffId||!sessionId||!deviceKeyPattern.test(key))throw new BadRequestException('Thiết bị đăng nhập không hợp lệ.');
    if(!id)return {deviceId:null,branchId:null,selected:false,enabled:false,legacy:false};
    this.authorizeBranch(u,id,true);await this.branch(id);
    const hash=digest(key),now=new Date(),browser=clean(b?.browser,50)||'Trình duyệt',platform=clean(b?.platform,50)||'Máy tính';
    const identity={branchId:id,staffId,sessionId,staffName:clean(u?.name,200)||staffId,staffCode:clean(u?.code,100),staffRole:admin(u)?'admin':clean(u?.role,100),browser,platform,lastSeenAt:now};
    for(let attempt=0;attempt<3;attempt++){
      try{
        return await this.db.$transaction(async tx=>{
          const d=await tx.musicDevice.upsert({where:{secretHash:hash},create:{secretHash:hash,label:browser+' · '+platform+' · '+hash.slice(0,6).toUpperCase(),...identity},update:identity});
          // If a browser is moved to a different branch, revoke its old
          // authorization. Retain leaseUntil so the old player stops first.
          await tx.musicStore.updateMany({where:{selectedDeviceId:d.id,branchId:{not:id}},data:resetDevice});
          const store=await tx.musicStore.findUnique({where:{branchId:id},select:{selectedDeviceId:true,deviceHash:true,enabled:true}});
          const selected=store?.selectedDeviceId===d.id&&store?.deviceHash===hash;
          return {deviceId:d.id,branchId:id,label:d.label,machineCode:hash.slice(0,6).toUpperCase(),selected,enabled:!!store?.enabled,legacy:!!store?.deviceHash&&!store.selectedDeviceId};
        },{isolationLevel:'Serializable'});
      }catch(e:any){if((e?.code==='P2034'||e?.code==='P2002')&&attempt<2)continue;throw e;}
    }
    throw new ConflictException('Đang cập nhật thiết bị.');
  }
  async devices(u:any){
    this.requireAdmin(u);
    const now=new Date();
    const rows=await this.db.musicDevice.findMany({where:{branch:{isActive:true}},orderBy:[{lastSeenAt:'desc'},{id:'asc'}],select:{id:true,secretHash:true,branchId:true,staffId:true,staffName:true,staffCode:true,staffRole:true,sessionId:true,browser:true,platform:true,label:true,lastSeenAt:true,createdAt:true,selectedBy:{select:{branchId:true,enabled:true}}}});
    const sessions=await this.db.staffSession.findMany({where:{id:{in:[...new Set(rows.map(d=>d.sessionId))]}},select:{id:true,staffId:true,revokedAt:true,expiresAt:true,sessionVersion:true,staff:{select:{isActive:true,sessionVersion:true}}}});
    const bySession=new Map(sessions.map(s=>[s.id,s]));
    return rows.map(({sessionId,selectedBy,secretHash,...d})=>({...d,machineCode:secretHash.slice(0,6).toUpperCase(),selected:selectedBy?.branchId===d.branchId,online:now.getTime()-d.lastSeenAt.getTime()<=DEVICE_ONLINE_MS&&sessionIsLive(bySession.get(sessionId),d.staffId,now)}));
  }
  async chooseDevice(u:any,id:string,b:any){
    this.requireAdmin(u);const deviceId=clean(b?.deviceId,200);
    if(!deviceId)throw new BadRequestException('Chọn một máy tính.');
    await this.store(id);
    try{
      return await this.db.$transaction(async tx=>{
        const d=await tx.musicDevice.findUnique({where:{id:deviceId}});
        if(!d||d.branchId!==id)throw new BadRequestException('Máy tính không thuộc chi nhánh này.');
        const now=new Date();
        const session=await tx.staffSession.findUnique({where:{id:d.sessionId},select:{staffId:true,revokedAt:true,expiresAt:true,sessionVersion:true,staff:{select:{isActive:true,sessionVersion:true}}}});
        if(now.getTime()-d.lastSeenAt.getTime()>DEVICE_ONLINE_MS||!sessionIsLive(session,d.staffId,now))throw new ConflictException('Máy không còn online. Đợi máy đăng nhập rồi chọn lại.');
        const current=await tx.musicStore.findUniqueOrThrow({where:{branchId:id}});
        if(current.selectedDeviceId===d.id&&current.deviceHash===d.secretHash)return {ok:true,enabled:current.enabled};
        // One device cannot be selected for two branches; and a branch holds
        // only one authorized digest. The old lease expires before new audio.
        await tx.musicStore.updateMany({where:{selectedDeviceId:d.id,branchId:{not:id}},data:resetDevice});
        await tx.musicStore.update({where:{branchId:id},data:{...resetDevice,selectedDeviceId:d.id,deviceHash:d.secretHash,deviceName:d.label}});
        return {ok:true,enabled:current.enabled};
      },{isolationLevel:'Serializable'});
    }catch(e:any){if(e?.code==='P2034'||e?.code==='P2002')throw new ConflictException('Trạng thái thiết bị vừa thay đổi, làm mới rồi thử lại.');throw e;}
  }
  async renameDevice(u:any,id:string,b:any){
    this.requireAdmin(u);const label=clean(b?.label,100);
    if(!label)throw new BadRequestException('Nhập tên máy tính.');
    await this.db.$transaction(async tx=>{
      const d=await tx.musicDevice.findUnique({where:{id}});
      if(!d)throw new NotFoundException('Không tìm thấy máy tính.');
      await tx.musicDevice.update({where:{id},data:{label}});
      await tx.musicStore.updateMany({where:{selectedDeviceId:id},data:{deviceName:label}});
    });
    return {ok:true};
  }
  async pair(u:any,id:string,b:any){
    this.requireAdmin(u);await this.store(id);
    const key=randomBytes(32).toString('hex');
    const paired=await this.db.musicStore.updateMany({where:{branchId:id,selectedDeviceId:null},data:{...resetDevice,enabled:true,deviceName:clean(b?.deviceName,100)||'Máy phát cửa hàng',deviceHash:digest(key)}});
    if(!paired.count)throw new ConflictException('Chi nhánh đang dùng máy được chọn từ xa. Hủy quyền máy hiện tại trước.');
    // Retain previous leaseUntil so a revoked machine has time to stop.
    return {deviceKey:key,branchId:id};
  }
  async unpair(u:any,id:string){
    this.requireAdmin(u);await this.store(id);
    await this.db.musicStore.update({where:{branchId:id},data:resetDevice});
    return {ok:true};
  }
  async command(u:any,id:string,b:any){
    this.requireAdmin(u);const s=await this.store(id);
    // Volume is independent of the playback queue and must not invalidate
    // an in-flight advance or cause a conflict with a player heartbeat.
    if(b?.action==='VOLUME'){
      const volume=integer(b.volume,0,100);
      await this.db.musicStore.update({where:{branchId:id},data:{volume}});
      return {ok:true,volume};
    }
    const data:any={revision:{increment:1}};
    switch(b?.action){
      case 'PLAY': {
        const pid=s.mode==='MANUAL'?s.manualPlaylistId:s.effectivePlaylistId||s.manualPlaylistId;
        if(!(await this.queue(pid)).items.length)throw new BadRequestException('Chọn playlist có bài sẵn sàng trước khi phát.');
        Object.assign(data,{mode:'MANUAL',manualPlaying:true,staffPaused:false,pauseUntil:null,manualPlaylistId:pid,lastError:null});break;
      }
      case 'PAUSE': data.mode='MANUAL';data.manualPlaying=false;data.staffPaused=false;data.pauseUntil=null;data.manualPlaylistId=s.mode==='MANUAL'?s.manualPlaylistId:s.effectivePlaylistId||s.manualPlaylistId;break;
      case 'AUTO': data.mode='AUTO';data.staffPaused=false;data.pauseUntil=null;break;
      case 'PLAYLIST': {
        const pid=clean(b.playlistId);
        if(!pid||(pid!==OWN_PLAYLIST&&!(await this.db.musicPlaylist.findUnique({where:{id:pid}}))))throw new BadRequestException('Playlist không tồn tại.');
        if(!(await this.queue(pid)).items.length)throw new BadRequestException('Playlist chưa có bài sẵn sàng.');
        Object.assign(data,{mode:'MANUAL',manualPlaylistId:pid,manualPlaying:true,staffPaused:false,pauseUntil:null,cursor:0,lastError:null});break;
      }
      case 'NEXT': case 'PREVIOUS': {
        const p=await this.queue(s.mode==='MANUAL'?s.manualPlaylistId:s.effectivePlaylistId||s.manualPlaylistId);
        data.cursor=nextIndex(s.cursor,p.items.length,b.action==='NEXT'?1:-1,p.shuffle);break;
      }
      default:throw new BadRequestException('Lệnh không hợp lệ.');
    }
    const updated=await this.db.musicStore.updateMany({where:{branchId:id,revision:s.revision},data});
    if(!updated.count)throw new ConflictException('Trạng thái vừa thay đổi. Vui lòng thử lại.');
    return {ok:true};
  }
  private async queue(pid:string|null){
    if(pid===OWN_PLAYLIST||pid?.startsWith(SINGLE_PREFIX)){
      const tracks=await this.db.musicTrack.findMany({where:{status:'READY',...(pid===OWN_PLAYLIST?{source:'OWN'}:{id:pid.slice(SINGLE_PREFIX.length)})},orderBy:[{createdAt:'asc'},{id:'asc'}]});
      return {items:tracks.map(track=>({trackId:track.id,track})),shuffle:pid===OWN_PLAYLIST};
    }
    const p=pid?await this.db.musicPlaylist.findUnique({where:{id:pid},include:{items:{where:{track:{status:'READY'}},orderBy:{position:'asc'},include:{track:true}}}}):null;
    return {items:p?.items||[],shuffle:!!p?.shuffle};
  }
  private async verifyDevice(u:any,id:string,b:any){
    this.authorizeBranch(u,id,true);
    const key=clean(b?.deviceKey,64),leaseId=clean(b?.leaseId,100);
    if(!/^[a-f0-9]{64}$/.test(key)||! /^[a-f0-9-]{36}$/.test(leaseId))throw new ForbiddenException('Thiết bị chưa được ghép.');
    await this.branch(id);
    const s=await this.db.musicStore.findUnique({where:{branchId:id}});
    const hash=digest(key);
    if(!s||!s.enabled||s.deviceHash!==hash)throw new ForbiddenException('Máy phát chưa được cấp quyền hoặc đã bị tắt.');
    if(s.selectedDeviceId){
      const d=await this.db.musicDevice.findUnique({where:{id:s.selectedDeviceId}});
      if(!d||d.secretHash!==hash||d.branchId!==id||u?.activeBranchId!==id||d.staffId!==String(u?.id||u?.sub||'')||d.sessionId!==String(u?.sessionId||''))
        throw new ForbiddenException('Máy hoặc tài khoản hiện tại chưa được cấp quyền phát.');
    }
    return {s,leaseId,hash};
  }
  async tick(u:any,id:string,b:any){
    const {s,leaseId,hash}=await this.verifyDevice(u,id,b);
    const now=new Date();
    // Single lease, atomic in PostgreSQL, including across backend replicas.
    const held=await this.db.musicStore.updateMany({where:{branchId:id,enabled:true,deviceHash:hash,OR:[{leaseId},{leaseUntil:null},{leaseUntil:{lte:now}}]},data:{leaseId,leaseUntil:new Date(now.getTime()+LEASE_MS),heartbeatAt:now}});
    if(!held.count)throw new ConflictException('Máy phát đang hoạt động ở tab khác. Hãy đóng tab đó và chờ tối đa 36 giây.');
    // A verified playback heartbeat is also evidence that its selected
    // browser is online, even if background registry polling is throttled.
    if(s.selectedDeviceId)await this.db.musicDevice.updateMany({where:{id:s.selectedDeviceId,secretHash:hash,branchId:id,staffId:String(u?.id||u?.sub||''),sessionId:String(u?.sessionId||''),lastSeenAt:{lt:new Date(now.getTime()-15000)}},data:{lastSeenAt:now}});
    let cur=await this.db.musicStore.findUniqueOrThrow({where:{branchId:id}});
    if(cur.leaseId!==leaseId||cur.deviceHash!==hash||!cur.enabled)throw new ForbiddenException();
    const rule=cur.mode==='AUTO'?selectRule((Array.isArray(cur.schedule)?cur.schedule:[]) as MusicRule[],now):null;
    const playlistId=cur.mode==='AUTO'?(rule?.playlistId||null):cur.manualPlaylistId;
    const intended=(cur.mode==='AUTO'?!!rule:cur.manualPlaying)&&!cur.staffPaused&&(!cur.pauseUntil||cur.pauseUntil<=now);
    let queue=await this.queue(playlistId);
    let cursor=playlistId===cur.effectivePlaylistId?Math.min(cur.cursor,Math.max(0,queue.items.length-1)):0;
    const desiredPlaying=intended&&queue.items.length>0;
    const changed=playlistId!==cur.effectivePlaylistId||desiredPlaying!==cur.desiredPlaying||cursor!==cur.cursor;
    const match=b?.revision===cur.revision&&b?.loadedTrackId===queue.items[cursor]?.trackId;
    const advance=!changed&&match&&desiredPlaying&&b?.advance===true;
    if(advance)cursor=nextIndex(cursor,queue.items.length,1,queue.shuffle);
    if(changed||advance){
      const cas=await this.db.musicStore.updateMany({where:{branchId:id,revision:cur.revision,leaseId,deviceHash:hash,enabled:true},data:{effectivePlaylistId:playlistId,desiredPlaying,cursor,revision:{increment:1}}});
      if(!cas.count)throw new ConflictException('Lệnh mới vừa đến. Đang đồng bộ lại.');
      cur=await this.db.musicStore.findUniqueOrThrow({where:{branchId:id}});
    }
    if(cur.leaseId!==leaseId||cur.deviceHash!==hash||!cur.enabled)throw new ForbiddenException();
    const track=queue.items[cursor]?.track||null;
    // A racing admin command must not receive a stale queue/revision pair.
    if(cur.effectivePlaylistId!==playlistId||cur.cursor!==cursor||cur.desiredPlaying!==desiredPlaying)throw new ConflictException('Đang cập nhật playlist.');
    const status=['PLAYING','PAUSED','BUFFERING','BLOCKED','ERROR','STOPPED'].includes(b?.status)?b.status:'STOPPED';
    const accepted={branchId:id,revision:cur.revision,leaseId,deviceHash:hash,enabled:true};
    const empty=intended&&!track;
    if(empty){
      // A live player has no usable queue, not an indefinitely pending command.
      await this.db.musicStore.updateMany({where:accepted,data:{actualRevision:cur.revision,actualStatus:'ERROR',actualTrackId:null,actualPosition:0,lastError:playlistId?'Playlist chưa có bài sẵn sàng.':'Chưa chọn playlist.'}});
    }else if(b?.revision===cur.revision && ((!desiredPlaying && status!=="PLAYING")||(!track&&!b?.loadedTrackId)||track?.id===b?.loadedTrackId||(!b?.loadedTrackId&&['ERROR','BUFFERING','BLOCKED'].includes(status)))){
      await this.db.musicStore.updateMany({where:accepted,data:{actualRevision:cur.revision,actualStatus:status,actualTrackId:track?.id===b?.loadedTrackId?track?.id||null:null,actualPosition:typeof b.position==='number'&&Number.isFinite(b.position)?Math.min(MAX_DURATION,Math.max(0,b.position)):0,lastError:clean(b?.error,400)||null}});
    }
    const shouldLoad=track&&desiredPlaying&&(b?.loadedTrackId!==track.id||b?.refreshUrl===true);
    let url:string|null=null;
    if(shouldLoad&&track){
      try{url=await this.storage.play(track.objectKey,track.duration);}
      catch{
        // Persist signing failures on the admin dashboard without leaking R2 keys.
        await this.db.musicStore.updateMany({where:accepted,data:{actualRevision:cur.revision,actualStatus:'ERROR',actualTrackId:null,actualPosition:0,lastError:'Không tạo được link phát từ kho R2. Kiểm tra cấu hình lưu trữ.'}});
        throw new ServiceUnavailableException('Không tạo được link phát từ kho R2.');
      }
    }
    return {revision:cur.revision,playing:desiredPlaying,volume:cur.volume,playlistId,localControl:!!cur.selectedDeviceId,staffPaused:cur.staffPaused,track:track?{id:track.id,title:track.title,artist:track.artist,duration:track.duration}:null,url,leaseMs:LEASE_MS};
  }
  async local(u:any,id:string,b:any){
    const action=b?.action;
    if(!['VOLUME','PAUSE','RESUME','PLAYLISTS','PLAYLIST'].includes(action))throw new BadRequestException('Lệnh không hợp lệ.');
    // Staff can only act on their active branch and the selected authenticated
    // device holding the live audio lease, never on a second tab or another store.
    const {s,leaseId,hash}=await this.verifyDevice(u,id,b);
    if(s.leaseId!==leaseId||!s.leaseUntil||s.leaseUntil<=new Date())throw new ForbiddenException('Tab này không giữ quyền phát.');
    if(!s.selectedDeviceId&&!admin(u))throw new ForbiddenException('Chỉ máy phát được chọn mới được điều khiển.');
    const leaseWhere={branchId:id,enabled:true,leaseId,deviceHash:hash,selectedDeviceId:s.selectedDeviceId,leaseUntil:{gt:new Date()}};
    if(action==='VOLUME'){
      const volume=integer(b.volume,0,100);
      const r=await this.db.musicStore.updateMany({where:leaseWhere,data:{volume}});
      if(!r.count)throw new ConflictException('Máy phát đã đổi. Thử lại.');
      return {ok:true,volume};
    }
    const allowed=s.staffPlaylistIds||[];
    if(action==='PLAYLISTS'){
      const ids=allowed.filter(pid=>!isSystem(pid));
      const saved=ids.length?await this.db.musicPlaylist.findMany({where:{id:{in:ids},items:{some:{track:{status:'READY'}}}},select:{id:true,name:true},orderBy:{name:'asc'}}):[];
      const own=allowed.includes(OWN_PLAYLIST)&&await this.db.musicTrack.count({where:{source:'OWN',status:'READY'}})>0;
      const ownMeta=own?await this.db.musicPlaylist.findUnique({where:{id:OWN_PLAYLIST},select:{name:true}}):null;
      return {playlists:[...(own?[{id:OWN_PLAYLIST,name:ownMeta?.name||OWN_NAME}]:[]),...saved]};
    }
    const data:any={revision:{increment:1}};
    if(action==='PAUSE'){
      // Leave the queue, cursor, AUTO schedule and admin master switch intact.
      data.staffPaused=true;
    }else if(action==='RESUME'){
      // Resume a local pause only; never reverse an admin's stop command.
      if(!s.staffPaused&&(!s.pauseUntil||s.pauseUntil<=new Date()))throw new ForbiddenException('Nhạc đã dừng từ Admin hoặc chưa đến lịch phát.');
      data.staffPaused=false;data.pauseUntil=null;
    }else{
      const pid=clean(b.playlistId,200);
      if(!pid||!allowed.includes(pid)||(isSystem(pid)&&pid!==OWN_PLAYLIST))throw new ForbiddenException('Playlist này chưa được Admin cấp quyền.');
      if(!(await this.queue(pid)).items.length)throw new BadRequestException('Playlist chưa có bài sẵn sàng.');
      Object.assign(data,{mode:'MANUAL',manualPlaylistId:pid,manualPlaying:true,staffPaused:false,pauseUntil:null,cursor:0,lastError:null});
    }
    // A concurrent admin change (including changing the allowlist) invalidates
    // the staff command; validate against the same revision under the live lease.
    const r=await this.db.musicStore.updateMany({where:{...leaseWhere,revision:s.revision},data});
    if(!r.count)throw new ConflictException('Trạng thái vừa thay đổi. Thử lại.');
    return {ok:true,revision:s.revision+1};
  }
  async release(u:any,id:string,b:any){
    const {leaseId,hash}=await this.verifyDevice(u,id,b);
    await this.db.musicStore.updateMany({where:{branchId:id,leaseId,deviceHash:hash},data:{leaseId:null,leaseUntil:null,actualStatus:'OFFLINE',heartbeatAt:null}});
    return {ok:true};
  }
}
