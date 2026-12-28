export const shifts=['S','C','T','F'] as const;
export type Shift=typeof shifts[number];
export type Assignment={day:number;branchId:string;staffId:string;shift:Shift;overtime:boolean;minutes:number};
export type Capacity={min:number;max:number};
export type Week={assignments:Assignment[];capacities:Record<string,Capacity>};
export type Times=Partial<Record<Shift,[number,number]>>;
export type Branch={times?:Times;defaults?:Times;effective?:string;id:string;name:string;isActive:boolean;defaultCapacity?:Capacity};
export const emptyWeek=():Week=>({assignments:[],capacities:{}});
export const norm=(s:string)=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').replace(/đ/gi,'d').toUpperCase().replace(/[^A-Z0-9]/g,'');
export const isQO=(b:Branch)=>norm(b.id)==='QO'||norm(b.id).includes('QUOCOAI')||norm(b.name).includes('QUOCOAI')||norm(b.name)==='QO';
export function range(b:Branch,s:Shift):[number,number]|null{
  if(b.times?.[s])return b.times[s]!;
  if(s==='S')return [480,720];
  if(s==='C')return [720,isQO(b)?1050:1080];
  if(s==='T')return [isQO(b)?1050:1080,1320];
  return isQO(b)&&s==='F'?[480,1050]:null;
}
export const overlaps=(a:[number,number],b:[number,number])=>a[0]<b[1]&&b[0]<a[1];
export const addDays=(d:string,n:number)=>{const x=new Date(d+'T00:00:00Z');x.setUTCDate(x.getUTCDate()+n);return x.toISOString().slice(0,10)};
export const vnToday=(now=new Date())=>new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Ho_Chi_Minh',year:'numeric',month:'2-digit',day:'2-digit'}).format(now);
export const cutoff=(week:string)=>addDays(week,-2);
export const locked=(week:string,now=new Date())=>vnToday(now)>=cutoff(week);
export const isMonday=(raw:unknown):raw is string=>{
 if(typeof raw!=='string'||!/^\d{4}-\d{2}-\d{2}$/.test(raw))return false;
 const d=new Date(raw+'T00:00:00Z');
 return Number.isFinite(d.getTime())&&d.getUTCDay()===1&&d.toISOString().slice(0,10)===raw;
};
export function normalCapacity(b:Branch):Capacity{
 const codes=[norm(b.id),norm(b.name)];
 if(codes.some(x=>x==='CL'||x.includes('CHUALANG')))return {min:1,max:1};
 if(codes.some(x=>['TH','XD'].includes(x)||x.includes('THAIHA')||x.includes('XADAN')))return {min:2,max:2};
 return {min:2,max:3};
}
export const cap=(w:Week,b:Branch)=>w.capacities[b.id]||b.defaultCapacity||normalCapacity(b);
export const key=(a:Assignment)=>JSON.stringify([a.day,a.branchId,a.staffId,a.shift,a.overtime]);
export const readWeek=(raw:any):Week=>({assignments:Array.isArray(raw?.assignments)?raw.assignments:[],capacities:raw?.capacities&&typeof raw.capacities==='object'&&!Array.isArray(raw.capacities)?raw.capacities:{}});
export const delta=(old:Assignment[],next:Assignment[])=>{
 const a=new Set(old.map(key)),b=new Set(next.map(key));
 return {removed:old.filter(x=>!b.has(key(x))),added:next.filter(x=>!a.has(key(x)))};
};
export function normalizeWeek(input:any,branches:Branch[]):Week{
 if(!Array.isArray(input?.assignments)||input.assignments.length>3000)throw Error('Dữ liệu lịch không hợp lệ.');
 const map=new Map(branches.map(b=>[b.id,b]));const capacities:Week['capacities']={};
 const raw=input.capacities??{};
 if(!raw||typeof raw!=='object'||Array.isArray(raw)||Object.keys(raw).length>branches.length)throw Error('Định biên không hợp lệ.');
 for(const [id,v] of Object.entries(raw) as [string,Capacity][]){
  if(!map.has(id)||!v||!Number.isInteger(v.min)||!Number.isInteger(v.max)||v.min<1||(v.min===1&&v.max!==1)||v.min>v.max||v.max>5||(v.min===2&&v.max>3))throw Error('Định biên thường 1, 2 hoặc 2–3 hoặc Tết 3–5 người.');
  capacities[id]={min:v.min,max:v.max};
 }
 const assignments:Assignment[]=input.assignments.map((x:any)=>{
  if(!x||!Number.isInteger(x.day)||x.day<0||x.day>6||typeof x.branchId!=='string'||typeof x.staffId!=='string'||!x.staffId||x.staffId.length>200||!shifts.includes(x.shift)||typeof x.overtime!=='boolean')throw Error('Dòng phân ca không hợp lệ.');
  const b=map.get(x.branchId),r=b&&range(b,x.shift);if(!r)throw Error('Ca không tồn tại tại chi nhánh này.');
  return {day:x.day,branchId:x.branchId,staffId:x.staffId,shift:x.shift,overtime:x.overtime,minutes:r[1]-r[0]};
 });
 return {assignments,capacities};
}
export function validateChanges(old:Week,next:Week,branches:Branch[]){
 // Check new assignments against the entire schedule. Legacy V1 conflicts can remain
 // until corrected, but may not acquire new overlaps or increase an already overfull cell.
 const map=new Map(branches.map(b=>[b.id,b]));
 const d=delta(old.assignments,next.assignments);
 const counts=new Map<string,number>();for(const a of next.assignments){const k=key(a);counts.set(k,(counts.get(k)||0)+1)}
 if([...counts.values()].some(n=>n>1))throw Error('Không thể nhập trùng một dòng phân ca.');
 for(const a of d.added){
  const r=range(map.get(a.branchId)!,a.shift)!;
  if(next.assignments.some(b=>b!==a&&b.staffId===a.staffId&&b.day===a.day&&overlaps(r,range(map.get(b.branchId)!,b.shift)!)))throw Error('Nhân viên đã có ca trùng giờ ở chi nhánh này hoặc chi nhánh khác.');
 }
 for(const b of branches)for(let day=0;day<7;day++)for(const s of ['S','C','T'] as const){
  const r=range(b,s)!;const coverage=(w:Week)=>new Set(w.assignments.filter(a=>a.branchId===b.id&&a.day===day&&range(b,a.shift)&&overlaps(r,range(b,a.shift)!)).map(a=>a.staffId)).size;
  const n=coverage(next),prev=coverage(old),limit=cap(next,b).max;
  if(n>limit&&(n>prev||limit<cap(old,b).max))throw Error(b.name+' '+s+' ngày '+(day+1)+': tối đa '+limit+' người (Full tính vào sáng và chiều).');
 }
}

export function firstOpenWeek(){
 const now=vnToday();
 const day=new Date(now+'T00:00:00Z').getUTCDay();
 return addDays(now,day===0?8:day===6?9:8-day);
}
export function checkTimes(b:Branch,raw:any):Times{
 const result:Times={};
 for(const k of shifts){
  if(k==='F'&&!isQO(b))continue;
  const t=raw?.[k];
  if(!Array.isArray(t)||t.length!==2||!t.every(Number.isInteger)||t[0]<0||t[1]>1439||t[0]>=t[1])
    throw Error(b.name+' · Giờ kết thúc phải sau giờ bắt đầu trong cùng ngày.');
  result[k]=[t[0],t[1]];
 }
 if(result.S![1]>result.C![0]||result.C![1]>result.T![0])throw Error(b.name+' · Ca sáng, chiều và tối phải theo thứ tự và không chồng giờ.');
 if(result.F&&(!overlaps(result.F,result.S!)||!overlaps(result.F,result.C!)||result.F[1]>result.T![0]))throw Error(b.name+' · Ca Full phải nằm trong cả khung sáng và chiều, không trùng ca tối.');
 return result;
}
