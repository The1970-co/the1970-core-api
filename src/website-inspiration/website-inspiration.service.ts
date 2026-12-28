import { normalize } from './inspiration-settings';
import { Injectable, BadRequestException, ServiceUnavailableException, OnModuleInit, OnModuleDestroy, Logger } from '@nestjs/common';
import { PrismaService } from '../prisma/prisma.service';
import { WebsiteCatalogService } from '../website-catalog/website-catalog.service';
import { createHash } from 'node:crypto';
import sharp = require('sharp');
import cloudinary from '../utils/cloudinary';
import { codes, cosine, hashDistance, Candidate } from './match';
import { SocialImageStorage, SocialStorageError, isFacebookImageUrl, isStoredSocialImage } from './social-image-storage';
import type { Prisma } from '@prisma/client';
const sha=(s:string)=>createHash('sha256').update(s).digest('hex');
const photoHosts=(process.env.INSPIRATION_IMAGE_HOSTS||'fbcdn.net,fbsbx.com,res.cloudinary.com').split(',').map(s=>s.trim().toLowerCase()).filter(Boolean);
function validImage(s:string){if(isStoredSocialImage(s))return true;try{const u=new URL(s);return u.protocol==='https:'&&!u.username&&!u.password&&(!u.port||u.port==='443')&&photoHosts.some(h=>u.hostname===h||u.hostname.endsWith('.'+h));}catch{return false;}}
@Injectable()
export class WebsiteInspirationService implements OnModuleInit,OnModuleDestroy {
 private readonly socialStorage=new SocialImageStorage();
 private nextR2RepairAt=0;
 private socialIngestBudget=30;
 private stopRequested=false;
 private progress:{phase:string;total:number;processed:number;failed:number;current:string|null;startedAt:number;posts?:number;imported?:number;duplicates?:number;skipped?:number}|null=null;
 private busy=false; private job: string|null=null; private lastResult: unknown=null; private lastError: string|null=null; private timer?:ReturnType<typeof setInterval>; private log=new Logger(WebsiteInspirationService.name);
 constructor(private db:PrismaService,private catalog:WebsiteCatalogService){}
 onModuleInit(){this.timer=setInterval(()=>{void this.scheduleTick().catch(()=>this.log.warn('Inspiration scheduler failed'));},60_000);this.timer.unref?.();}
 private async cycle(){if(this.job)return;this.start('cycle');}
 start(kind:'sync'|'history'|'index'|'analyze'|'cycle'|'indexAll'|'analyzeAll'|'all'|'errors'|'one'|'reviewAll'|'indexOne'|'internal'|'detect'|'range'|'incremental'|'bulkPublish'|'bulkHide'|'internalAll'|'detectAll'|'postConvert'|'r2Repair',photoId?:string,options?:any){
  if(this.job||this.busy)throw new BadRequestException('Đang có tác vụ chạy');
  if(kind==='indexOne'&&!photoId)throw new BadRequestException('Thiếu ID sản phẩm');
  this.job=kind;this.socialIngestBudget=Math.max(1,Math.min(100,Math.floor(Number(process.env.R2_SOCIAL_SYNC_ARCHIVE_LIMIT)||30)));this.lastError=null;this.lastResult=null;this.progress=null;this.stopRequested=false;
  void (async()=>{try{
   if(kind==='range'){
    const sync=await this.syncRange(options);
    if(options?.detectAfter===true&&!this.stopRequested){
     const range=this.range(options);let done=0,failed=0;
     for(let i=0;i<100&&!this.stopRequested;i++){const result=await this.detect({...options,all:true,retry:false,autoDraft:false});done+=result.done;failed+=result.failed;if(result.done+result.failed<500)break;}
     const remaining=await this.db.inspirationPhoto.count({where:{postedAt:{gte:range.from,lt:range.to},internalAnalyzedAt:null}});
     this.lastResult={...sync,detection:{done,failed,remaining},stopped:this.stopRequested};
    }else this.lastResult=sync;
   }
   else if(kind==='incremental')this.lastResult=await this.incremental();
   else if(kind==='internal'||kind==='internalAll')this.lastResult=await this.indexInternal(kind==='internalAll');
   else if(kind==='bulkPublish'||kind==='bulkHide')this.lastResult=await this.bulk(options,kind==='bulkHide',true);
   else if(kind==='detect')this.lastResult=await this.detect(options);
   else if(kind==='detectAll')this.lastResult=await this.detect({...options,all:true,autoDraft:false});
   else if(kind==='postConvert')this.lastResult=await this.convertPosts(options);
   else if(kind==='r2Repair')this.lastResult=await this.repairSocialImages(options);
   else if(kind==='cycle'){const sync=await this.sync(false);const history=!this.stopRequested&&process.env.INSPIRATION_AUTO_HISTORY==='true'?await this.sync(true):null;const index=!this.stopRequested?await this.index():null;const analyze=!this.stopRequested?await this.analyze():null;this.lastResult={sync,history,index,analyze};}
   else if(kind==='all'){const index=await this.index(true);const analyze=!this.stopRequested?await this.analyze(true,undefined,'review'):null;this.lastResult={index,analyze,stopped:this.stopRequested};}
   else if(kind==='sync')this.lastResult=await this.incremental();
   else if(kind==='history')this.lastResult=await this.sync(true);
   else if(kind==='index'||kind==='indexAll'||kind==='indexOne')this.lastResult=await this.index(kind!=='index',kind==='indexOne'?photoId:undefined);
   else this.lastResult=await this.analyze(kind!=='analyze',photoId,kind==='errors'?'errors':kind==='reviewAll'?'review':'pending');
  }catch(e){this.lastError=e instanceof BadRequestException||e instanceof ServiceUnavailableException?e.message:'Tác vụ thất bại; kiểm tra log và cấu hình';this.log.warn('Inspiration job failed');}finally{this.job=null;}})();return {started:kind};
 }
 stop(){if(!this.job)throw new BadRequestException('Không có tác vụ đang chạy');this.stopRequested=true;return {stopping:true};}
 private beginProgress(phase:string,total:number){this.progress={phase,total,processed:0,failed:0,current:null,startedAt:Date.now()};}
 private tick(failed:boolean){if(this.progress){this.progress.processed++;if(failed)this.progress.failed++;this.progress.current=null;}}
 private errorReason(e:unknown){const m=e instanceof Error?e.message:'';return ['Image host not allowed','Image download failed','Image too large','Missing worker secret','Embedding worker failed','Invalid embedding'].includes(m)?m:e instanceof Error?e.name:'Unknown error';}
 onModuleDestroy(){if(this.timer)clearInterval(this.timer);this.socialStorage.destroy();}
 private config(){const page=process.env.FB_PAGE_ID||'',token=process.env.FB_PAGE_ACCESS_TOKEN||'',version=process.env.FB_GRAPH_VERSION||'';if(!/^\d+$/.test(page)||!token||!/^v\d+\.\d+$/.test(version))throw new ServiceUnavailableException('Cần FB_PAGE_ID, FB_PAGE_ACCESS_TOKEN, FB_GRAPH_VERSION trên backend');return {page,token,version};}
 private async graph(path:string,params:Record<string,string>){const {token,version}=this.config();const u=new URL(`https://graph.facebook.com/${version}/${path}`);for(const [k,v] of Object.entries(params))u.searchParams.set(k,v);const r=await fetch(u,{headers:{Authorization:`Bearer ${token}`},signal:AbortSignal.timeout(25000),redirect:'error'});const j:any=await r.json();if(!r.ok||j.error)throw new BadRequestException(`Meta API lỗi ${j.error?.code||r.status}; kiểm tra token/quyền Page`);return j;}
 private async bytes(url:string){if(!validImage(url))throw Error('Image host not allowed');const r=await fetch(url,{redirect:'error',signal:AbortSignal.timeout(15000)});if(!r.ok||!r.body)throw Error('Image download failed');const reader=r.body.getReader();let n=0;const chunks:Uint8Array[]=[];try{while(true){const {value,done}=await reader.read();if(done)break;n+=value.length;if(n>12*1024*1024)throw Error('Image too large');chunks.push(value);}}finally{await reader.cancel().catch(()=>{});}return Buffer.concat(chunks);}
 private async features(url:string){const bytes=await this.bytes(url);const img=sharp(bytes,{limitInputPixels:25000000}).rotate();const raw=await img.clone().resize(9,8,{fit:'fill'}).greyscale().removeAlpha().raw().toBuffer();let fingerprint='';for(let y=0;y<8;y++)for(let x=0;x<8;x++)fingerprint+=raw[y*9+x]>raw[y*9+x+1]?'1':'0';let vector:number[]|undefined;const worker=process.env.VISUAL_WORKER_URL;if(worker){const secret=process.env.VISUAL_WORKER_SECRET;if(!secret)throw Error('Missing worker secret');const data=await img.resize(512,512,{fit:'inside',withoutEnlargement:true}).jpeg().toBuffer();const r=await fetch(worker.replace(/\/$/,'')+'/embed',{method:'POST',headers:{'Content-Type':'image/jpeg',Authorization:`Bearer ${secret}`},body:new Uint8Array(data),signal:AbortSignal.timeout(60000),redirect:'error'});if(!r.ok)throw Error('Embedding worker failed');const j:any=await r.json();if(!Array.isArray(j.vector)||!j.vector.length||!j.vector.every(Number.isFinite))throw Error('Invalid embedding');vector=j.vector;}return {fingerprint,vector};}
 private async listings(){const [vn,intl]=await Promise.all([this.catalog.publicList('VN'),this.catalog.publicList('INTERNATIONAL')]);return [...new Map([...vn,...intl].map(p=>[p.id,p])).values()];}
 // The published website image gallery is the sole indexing source. Never use inventory variant images or cover fallbacks.
 private imageUrls(p:{images:{url?:string|null}[]}){return [...new Set(p.images.map(i=>i.url).filter((u):u is string=>typeof u==='string'&&u.trim().length>0).map(u=>u.trim()))];}
 private indexReady(vector:unknown){return !process.env.VISUAL_WORKER_URL||(Array.isArray(vector)&&vector.length>0);}
 async coverage(query:string,offset=0){const [rows,index]=await Promise.all([this.listings(),this.db.inspirationIndex.findMany({where:{NOT:{listingId:{startsWith:"internal:"}}},select:{id:true,vector:true}})]);const known=new Set(index.filter(x=>this.indexReady(x.vector)).map(x=>x.id));const items=rows.map(p=>{const urls=this.imageUrls(p);const photos=urls.map(url=>({url,state:!validImage(url)?'BLOCKED':known.has(sha(p.id+'|'+url))?'INDEXED':'PENDING'}));return {id:p.id,name:p.name,imageUrl:p.imageUrl,total:urls.length,indexed:photos.filter(x=>x.state==='INDEXED').length,blocked:photos.filter(x=>x.state==='BLOCKED').length,photos,search:[p.name,p.slug,p.titleVi,p.titleEn,...p.variants.map(v=>v.sku)].join(' ').toLowerCase()};});const filtered=items.filter(p=>p.search.includes(query.trim().toLowerCase()));return {products:items.length,complete:items.filter(p=>p.total>0&&p.indexed===p.total).length,images:items.reduce((n,p)=>n+p.total,0),indexed:items.reduce((n,p)=>n+p.indexed,0),total:filtered.length,items:filtered.slice(offset,offset+30).map(({search,...p})=>p)};}
 private async activeIndexCount(){const [rows,index]=await Promise.all([this.listings(),this.db.inspirationIndex.findMany({where:{NOT:{listingId:{startsWith:"internal:"}}},select:{id:true,vector:true}})]);const known=new Set(index.filter(x=>this.indexReady(x.vector)).map(x=>x.id));return rows.reduce((n,p)=>n+this.imageUrls(p).filter(u=>validImage(u)&&known.has(sha(p.id+'|'+u))).length,0);}

 private async exclusive<T>(fn:()=>Promise<T>){if(this.busy)throw new BadRequestException('Đang xử lý tác vụ khác');this.busy=true;try{return await fn();}finally{this.busy=false;}}
 async index(all=false,listingId?:string){return this.exclusive(async()=>{
  const rows=await this.listings();const old=await this.db.inspirationIndex.findMany({where:{NOT:{listingId:{startsWith:"internal:"}}},select:{id:true,vector:true}});const known=new Map(old.map(x=>[x.id,x.vector]));
  const tasks=rows.filter(p=>!listingId||p.id===listingId).flatMap(p=>this.imageUrls(p).filter(validImage).map(url=>({id:sha(p.id+'|'+url),listingId:p.id,url,name:p.name}))).filter(x=>!known.has(x.id)||(!!process.env.VISUAL_WORKER_URL&&(!Array.isArray(known.get(x.id))||!(known.get(x.id) as unknown[]).length)));
  const batch=all?tasks:tasks.slice(0,20);this.beginProgress('index',batch.length);let added=0,failed=0;const failures:{id:string;reason:string}[]=[];
  for(const t of batch){if(this.stopRequested)break;this.progress!.current=t.name;let error=false;try{const f=await this.features(t.url);await this.db.inspirationIndex.upsert({where:{id:t.id},create:{id:t.id,listingId:t.listingId,imageUrl:t.url,fingerprint:f.fingerprint,vector:f.vector},update:{fingerprint:f.fingerprint,vector:f.vector}});added++;}catch(e){error=true;failed++;const reason=this.errorReason(e);if(failures.length<100)failures.push({id:t.id,reason});this.log.warn(`Index ${t.id.slice(0,12)}: ${reason}`);}this.tick(error);}
  return {added,failed,remaining:tasks.length-added,failures,stopped:this.stopRequested};
 });}
 async sync(history:boolean){return this.exclusive(async()=>{const {page}=this.config();const state=await this.db.inspirationSyncState.upsert({where:{id:page},create:{id:page},update:{}});if(history&&state.completed)return {imported:0,completed:true};const params:Record<string,string>={fields:'id,message,created_time,permalink_url,attachments{media_type,media,target,subattachments.limit(100){media_type,media,target}}',limit:'10'};if(history&&state.cursor)params.after=state.cursor;const result=await this.graph(page+'/published_posts',params);const {imported}=await this.ingest(page,result);const next=result.paging?.next?result.paging?.cursors?.after:null;await this.db.inspirationSyncState.update({where:{id:page},data:{lastSync:new Date(),...(history?{cursor:next,completed:!next}:{})}});return {imported,completed:history?!next:false};});}
 async analyze(all=false,photoId?:string,selection:'pending'|'errors'|'review'='pending',dateWindow?:{from:Date;to:Date}){return this.exclusive(async()=>{
  const [rows,index,photos]=await Promise.all([this.listings(),this.db.inspirationIndex.findMany({where:{NOT:{listingId:{startsWith:"internal:"}}}}),this.db.inspirationPhoto.findMany({where:photoId?{id:photoId}:selection==='errors'?{status:'ERROR'}:selection==='review'?{OR:[{status:'PENDING'},{status:'REVIEW'},{status:'ERROR'}]}:{status:'PENDING',...(dateWindow?{postedAt:{gte:dateWindow.from,lt:dateWindow.to}}:{})},...(all?{}:{take:10}),orderBy:[{postedAt:dateWindow?'asc':'desc'},{id:'desc'}]})]);
  if(photoId&&!photos.length)throw new BadRequestException('Không tìm thấy ảnh');
  this.beginProgress('analyze',photos.length);let done=0,failed=0;const byId=new Map(rows.map(p=>[p.id,p]));const activeUrls=new Map(rows.map(p=>[p.id,new Set(this.imageUrls(p))]));const failures:{id:string;reason:string}[]=[];
  for(const photo of photos){if(this.stopRequested)break;this.progress!.current=photo.id;let error=false;try{
   const f=await this.features(photo.imageUrl);const found=new Map<string,Candidate>();const evidence=new Map<string,{visual:number;hash:number;code:boolean}>();const ev=(id:string)=>{let e=evidence.get(id);if(!e){e={visual:0,hash:0,code:false};evidence.set(id,e);}return e;};
   const put=(id:string,score:number,reason:string)=>{const p=byId.get(id);if(p&&score>(found.get(id)?.score||0))found.set(id,{id,name:p.name,slug:p.slug,score,reason,imageUrl:p.imageUrl||''});};
   const cs=codes(photo.caption);for(const p of rows){const pc=codes([p.name,p.titleVi,p.titleEn,...p.variants.map(v=>v.sku)].join(' '));if(cs.some(c=>pc.includes(c)))ev(p.id).code=true;}
   for(const x of index){const p=byId.get(x.listingId);if(!p||!validImage(x.imageUrl)||!activeUrls.get(p.id)?.has(x.imageUrl))continue;const e=ev(x.listingId);const d=hashDistance(f.fingerprint,x.fingerprint);if(d<=12)e.hash=Math.max(e.hash,1-d/64);if(f.vector&&Array.isArray(x.vector))e.visual=Math.max(e.visual,Math.min(1,cosine(f.vector,x.vector as number[])));}for(const [id,e] of evidence){const near=e.hash>=.94&&(!f.vector||e.visual>=.80);const score=near?Math.max(e.hash,e.visual):Math.min(.99,e.visual+(e.code&&e.visual>=.65?.035:0));if(score>=.45)put(id,score,near?'Ảnh gần trùng'+(e.code?' + mã bài viết':''):e.code?'AI + mã bài viết':'AI tương đồng');else if(e.code)put(id,.40,'Mã trong bài viết · chưa xác minh bằng ảnh');}
   const candidates=[...found.values()].sort((a,b)=>b.score-a.score).slice(0,8);
   await this.db.inspirationPhoto.update({where:{id:photo.id},data:{fingerprint:f.fingerprint,candidates,status:photo.status==='APPROVED'?'APPROVED':'REVIEW'}});done++;
  }catch(e){error=true;failed++;const reason=this.errorReason(e);if(failures.length<100)failures.push({id:photo.id,reason});this.log.warn(`Analyze ${photo.id.slice(0,12)}: ${reason}`);if(photo.status!=='APPROVED')await this.db.inspirationPhoto.update({where:{id:photo.id},data:{status:'ERROR'}});}this.tick(error);}
  return {done,failed,remaining:photos.length-done-failed,failures,stopped:this.stopRequested};
 });}

 private async setting(key:string){const x=await this.db.systemSetting.findUnique({where:{key:'inspiration.v7.'+key}});return (x?.value||{}) as any;}
 private async putSetting(key:string,value:any){await this.db.systemSetting.upsert({where:{key:'inspiration.v7.'+key},create:{key:'inspiration.v7.'+key,value},update:{value}});}
 async automation(){const x=await this.setting('automation');return {enabled:x.enabled===true,hours:[1,3,6,12,24,48].includes(x.hours)?x.hours:24,analyze:x.analyze!==false,publish:x.publish===true,detect:x.detect!==false,draft:x.draft===true,lastAttempt:x.lastAttempt||null};}
 async saveAutomation(b:any){if(this.job||this.busy)throw new BadRequestException('Đang xử lý');const old=await this.automation();const next={enabled:b?.enabled===true,hours:[1,3,6,12,24,48].includes(Number(b?.hours))?Number(b.hours):24,analyze:b?.analyze===true,publish:b?.publish===true,detect:b?.detect===true,draft:b?.draft===true,lastAttempt:old.lastAttempt};await this.putSetting('automation',next);return next;}
 private async scheduleTick(){
  if(this.job||this.busy)return;
  const a=await this.automation();
  if(this.job||this.busy)return;
  if(a.enabled&&Date.now()-Date.parse(a.lastAttempt||'1970-01-01')>=a.hours*3600000){this.start('incremental');return;}
  if(process.env.R2_SOCIAL_BACKFILL_ENABLED!=='false'&&this.socialStorage.ready()&&Date.now()>=this.nextR2RepairAt){
   this.start('r2Repair',undefined,{automatic:true});
  }
 }
 private range(b:any){const f=String(b?.from||''),t=String(b?.to||'');const parse=(x:string)=>{if(!/^\d{4}-\d{2}-\d{2}$/.test(x))throw new BadRequestException('Ngày không hợp lệ');const d=new Date(x+'T00:00:00+07:00');if(!Number.isFinite(+d)||new Date(+d+7*3600000).toISOString().slice(0,10)!==x)throw new BadRequestException('Ngày không hợp lệ');return d;};const from=parse(f),to=new Date(+parse(t)+86400000);if(+from>=+to)throw new BadRequestException('Khoảng ngày không hợp lệ');return {from,to};}
 private collectFacebookAttachments(post:any):any[]{
  const collect=(a:any):any[]=>a?.subattachments?.data?.length?a.subattachments.data.flatMap(collect):[a];
  return (post.attachments?.data||[]).flatMap(collect);
 }
 private async ingest(page:string,result:any){
  let imported=0,duplicates=0,skipped=0;
  for(const post of result.data||[]){
   for(const a of this.collectFacebookAttachments(post)){
    const url=a?.media?.image?.src;
    if(a.media_type!=='photo'||typeof url!=='string'||!validImage(url)){skipped++;continue;}
    const id=sha(page+'|'+post.id+'|'+(a.target?.id||new URL(url).pathname));
    const current=await this.db.inspirationPhoto.findUnique({where:{id},select:{id:true,imageUrl:true}});
    let chosen=current&&!isFacebookImageUrl(current.imageUrl)?current.imageUrl:url;
    if(isFacebookImageUrl(chosen)&&isFacebookImageUrl(url)&&this.socialStorage.ready()&&this.socialIngestBudget>0){
     this.socialIngestBudget--;
     try{chosen=await this.socialStorage.archive(id,()=>this.bytes(url));}
     catch(e){if(e instanceof SocialStorageError)this.log.warn('Social R2 temporarily unavailable; retry via repair job');}
    }
    const metadata={caption:String(post.message||''),permalink:String(post.permalink_url||'')};
    const saved=await this.db.inspirationPhoto.upsert({where:{id},create:{id,postId:post.id,imageUrl:chosen,...metadata,postedAt:new Date(post.created_time)},update:metadata,select:{imageUrl:true}});
    // A sync must never overwrite an archived image, even if another job saved it concurrently.
    if(isFacebookImageUrl(saved.imageUrl)&&saved.imageUrl!==chosen){
     await this.db.inspirationPhoto.updateMany({where:{id,imageUrl:saved.imageUrl},data:{imageUrl:chosen}});
    }
    if(!current)imported++;else duplicates++;
   }
  }
  return {imported,duplicates,skipped};
 }
 private socialLegacyWhere():Prisma.InspirationPhotoWhereInput{
  return {OR:[{imageUrl:{contains:'fbcdn.net/'}},{imageUrl:{contains:'fbsbx.com/'}}]};
 }
 async socialR2Status(){
  const legacy=this.socialLegacyWhere();
  const [remaining,published,state]=await Promise.all([
   this.db.inspirationPhoto.count({where:legacy}),
   this.db.inspirationPhoto.count({where:{AND:[legacy,{visible:true,status:'APPROVED'}]}}),
   this.setting('r2Repair'),
  ]);
  return {configured:this.socialStorage.configured(),automatic:process.env.R2_SOCIAL_BACKFILL_ENABLED!=='false',remaining,published,job:this.job,state};
 }
 private async freshSocialSources(postId:string){
  const {page}=this.config();
  if(!/^\d+(?:_\d+)?$/.test(postId))throw new BadRequestException('Post ID không hợp lệ');
  const post=await this.graph(postId,{fields:'attachments{media_type,media,target,subattachments.limit(100){media_type,media,target}}'});
  const ids=new Map<string,string>();
  const names=new Map<string,string|null>();
  for(const a of this.collectFacebookAttachments(post)){
   const url=a?.media?.image?.src;
   if(a.media_type!=='photo'||typeof url!=='string'||!isFacebookImageUrl(url))continue;
   const path=new URL(url).pathname;
   const target=String(a.target?.id||'');
   if(target)ids.set(sha(page+'|'+postId+'|'+target),url);
   ids.set(sha(page+'|'+postId+'|'+path),url);
   const name=path.split('/').pop()||'';
   if(/^\d+_\d+_\d+_[a-z]\.(jpg|jpeg|png|webp)$/i.test(name)){
    if(!names.has(name))names.set(name,url);
    else if(names.get(name)!==url)names.set(name,null);
   }
  }
  return {ids,names};
 }
 private async repairSocialImages(options:any){
  if(!this.socialStorage.configured())throw new ServiceUnavailableException('Cần R2_SOCIAL_BUCKET và R2_SOCIAL_PUBLIC_BASE_URL cùng thông tin R2');
  const interval=Math.max(1,Math.min(30,Math.floor(Number(process.env.R2_SOCIAL_BACKFILL_INTERVAL_MINUTES)||2)))*60000;
  this.nextR2RepairAt=Date.now()+interval;
  const batch=Math.max(1,Math.min(50,Math.floor(Number(process.env.R2_SOCIAL_BACKFILL_BATCH)||20)));
  const previous=await this.setting('r2Repair');
  if(options?.automatic&&Number(previous.nextAt)>Date.now()){
   this.nextR2RepairAt=Number(previous.nextAt);return {waiting:true,nextAt:new Date(this.nextR2RepairAt).toISOString()};
  }
  let phase: 'public'|'other'=options?.reset===true?'public':previous.phase==='other'?'other':'public';
  let postId=options?.reset===true?'':String(previous.postId||'');
  let photoId=options?.reset===true?'':String(previous.photoId||'');
  let totalSaved=Number(previous.totalSaved)||0;
  let sweepFailed=options?.reset===true?0:Number(previous.sweepFailed)||0;
  let saved=0,failed=0,attempted=0,complete=false,blocked=false;
  const failures:{id:string;reason:string}[]=[];
  const cache=new Map<string,Promise<Awaited<ReturnType<WebsiteInspirationService['freshSocialSources']>>>>();
  const started=Date.now();
  let rows:{id:string;postId:string;imageUrl:string}[]=[];
  for(let pass=0;pass<2;pass++){
   const scope:Prisma.InspirationPhotoWhereInput=phase==='public'?{visible:true,status:'APPROVED'}:{OR:[{visible:false},{status:{not:'APPROVED'}}]};
   const cursor:Prisma.InspirationPhotoWhereInput=postId?{OR:[{postId:{lt:postId}},{postId,id:{gt:photoId}}]}:{};
   rows=await this.db.inspirationPhoto.findMany({where:{AND:[this.socialLegacyWhere(),scope,cursor]},select:{id:true,postId:true,imageUrl:true},orderBy:[{postId:'desc'},{id:'asc'}],take:batch});
   if(rows.length)break;
   if(phase==='public'){phase='other';postId='';photoId='';}
   else {complete=true;phase='public';postId='';photoId='';break;}
  }
  this.beginProgress('r2Repair',rows.length);
  for(const row of rows){
   if(this.stopRequested||Date.now()-started>60000)break;
   if(!isFacebookImageUrl(row.imageUrl)){postId=row.postId;photoId=row.id;continue;}
   attempted++;if(this.progress)this.progress.current=row.id;
   try{
    const url=await this.socialStorage.archive(row.id,async()=>{
     let pending=cache.get(row.postId);
     if(!pending){pending=this.freshSocialSources(row.postId);cache.set(row.postId,pending);}
     const fresh=await pending;
     const originalName=new URL(row.imageUrl).pathname.split('/').pop()||'';
     const source=fresh.ids.get(row.id)||fresh.names.get(originalName);
     if(!source)throw new BadRequestException('Không xác định đúng ảnh trong bài Facebook');
     return this.bytes(source);
    });
    const result=await this.db.inspirationPhoto.updateMany({where:{id:row.id,imageUrl:row.imageUrl},data:{imageUrl:url}});
    saved+=result.count;totalSaved+=result.count;
    this.tick(false);
   }catch(e){
    failed++;const reason=e instanceof SocialStorageError?'R2 chưa sẵn sàng':e instanceof BadRequestException?e.message:this.errorReason(e);
    if(failures.length<20)failures.push({id:row.id,reason});
    this.tick(true);
    // Do not skip the cursor on a systemic storage or Page-token failure.
    if(e instanceof SocialStorageError||/Meta API lỗi (190|10|200|4|17|32|613|80001)(;|$)/.test(reason)){blocked=true;break;}
    sweepFailed++;
   }
   postId=row.postId;photoId=row.id;
  }
  const nextAt=blocked?Date.now()+300000:complete?Date.now()+(sweepFailed>0?60:30)*60000:Date.now()+interval;
  this.nextR2RepairAt=nextAt;
  const state={phase,postId,photoId,totalSaved,sweepFailed:complete?0:sweepFailed,lastSweepFailed:complete?sweepFailed:previous.lastSweepFailed??null,nextAt,lastRun:new Date().toISOString(),lastBatch:{attempted,saved,failed,blocked,failures}};
  await this.putSetting('r2Repair',state);
  this.log.log('Social R2 repair: '+JSON.stringify({attempted,saved,failed,complete,blocked}));
  return {attempted,saved,failed,complete,blocked,stopped:this.stopRequested,nextAt:new Date(nextAt).toISOString(),failures};
 }
 private async windowSync(key:string,from:Date,to:Date,limit:number,pages:number){const {page}=this.config();const id=page+':v7:'+key;const state=await this.db.inspirationSyncState.upsert({where:{id},create:{id},update:{}});if(state.completed)return {imported:0,duplicates:0,skipped:0,posts:0,completed:true,pages:0,alreadyCompleted:true};let cursor=state.cursor,imported=0,duplicates=0,skipped=0,posts=0,done=false,count=0;this.beginProgress('sync',pages);if(this.progress)Object.assign(this.progress,{posts,imported,duplicates,skipped});for(;count<pages&&!this.stopRequested;count++){const params:Record<string,string>={fields:'id,message,created_time,permalink_url,attachments{media_type,media,target,subattachments.limit(100){media_type,media,target}}',limit:String(limit),since:String(Math.floor(+from/1000)),until:String(Math.floor(+to/1000))};if(cursor)params.after=cursor;if(this.progress)this.progress.current='Đang tải lượt '+(count+1)+' từ Facebook';const result=await this.graph(page+'/published_posts',params);const data=(result.data||[]).filter((post:any)=>{const t=Date.parse(post.created_time);return t>=+from&&t<+to;});const stats=await this.ingest(page,{...result,data});posts+=data.length;imported+=stats.imported;duplicates+=stats.duplicates;skipped+=stats.skipped;if(this.progress)Object.assign(this.progress,{posts,imported,duplicates,skipped});this.tick(false);const next=result.paging?.next?result.paging?.cursors?.after:null;if(result.paging?.next&&(!next||next===cursor))throw new BadRequestException('Facebook không trả cursor tiếp theo hợp lệ');cursor=next||null;done=!cursor;await this.db.inspirationSyncState.update({where:{id},data:{cursor,completed:done,lastSync:new Date()}});if(done){count++;break;}}return {imported,duplicates,skipped,posts,completed:done,pages:count,stopped:this.stopRequested};}
 private async syncRange(b:any){const {from,to}=this.range(b);const limit=[10,20,50,100].includes(Number(b?.limit))?Number(b.limit):20;const key='range:'+from.toISOString()+':'+to.toISOString();if(b?.reset===true){const {page}=this.config();await this.db.inspirationSyncState.deleteMany({where:{id:page+':v7:'+key}});}return this.windowSync(key,from,to,limit,b?.all===true?100:1);}
 private async incremental(){
  const a=await this.automation();await this.putSetting('automation',{...a,lastAttempt:new Date().toISOString()});
  const {page}=this.config();const state=await this.setting('incremental:'+page);const end=state.end?new Date(state.end):new Date();const from=state.from?new Date(state.from):new Date((state.watermark?Date.parse(state.watermark):+end-a.hours*3600000)-3600000);
  const processSince=state.processSince?new Date(state.processSince):from;
  await this.putSetting('incremental:'+page,{...state,from:from.toISOString(),end:end.toISOString(),processSince:processSince.toISOString()});
  const result=await this.windowSync('new:'+from.toISOString()+':'+end.toISOString(),from,end,20,20);
  if(result.completed)await this.putSetting('incremental:'+page,{watermark:end.toISOString(),processSince:processSince.toISOString()});
  const dates={from:new Date(+processSince+7*3600000).toISOString().slice(0,10),to:new Date(+end+7*3600000).toISOString().slice(0,10),exactFrom:processSince,exactTo:end};
  if(!this.stopRequested&&a.analyze){await this.index();for(let i=0;i<10&&!this.stopRequested;i++){const x=await this.analyze(false,undefined,'pending',{from:processSince,to:end});if(x.done+x.failed<10)break;}}
  if(!this.stopRequested&&a.detect&&process.env.VISUAL_WORKER_URL){await this.indexInternal();for(let i=0;i<10&&!this.stopRequested;i++){const x=await this.detect({...dates,autoDraft:false});if(x.done+x.failed<20)break;}}
  if(!this.stopRequested&&a.publish)await this.bulk({...dates,link:true,unmatched:true},false,true);
  return result;
 }
 private async internalRows(){return this.db.product.findMany({where:{status:'ACTIVE'},orderBy:[{createdAt:'desc'},{id:'asc'}],select:{id:true,name:true,slug:true,imageUrl:true,variants:{where:{status:'ACTIVE'},select:{sku:true,color:true,imageUrl:true}}}});}
 private internalTasks(rows:Awaited<ReturnType<WebsiteInspirationService['internalRows']>>){return rows.flatMap(p=>[...new Set([p.imageUrl,...p.variants.map(v=>v.imageUrl)].filter((u):u is string=>typeof u==='string'&&!!u.trim()).map(u=>u.trim()))].map(url=>({id:sha('internal:'+p.id+'|'+url),listingId:'internal:'+p.id,url,name:p.name,productId:p.id})));}
 async internalCoverage(q='',offset=0){
  const rows=await this.internalRows(),tasks=this.internalTasks(rows);
  const [index,state]=await Promise.all([this.db.inspirationIndex.findMany({where:{listingId:{startsWith:'internal:'}},select:{id:true,vector:true}}),this.setting('internalFailures')]);
  const known=new Set(index.filter(x=>Array.isArray(x.vector)&&x.vector.length).map(x=>x.id));
  const errors:Record<string,string>=state.errors||{};
  const grouped=new Map<string,typeof tasks>();for(const t of tasks){const g=grouped.get(t.productId)||[];g.push(t);grouped.set(t.productId,g);}
  const items=rows.map(p=>{const photos=(grouped.get(p.id)||[]).map(t=>({url:t.url,state:!validImage(t.url)?'BLOCKED':known.has(t.id)?'INDEXED':errors[t.id]?'ERROR':'PENDING',reason:errors[t.id]||null}));return {id:p.id,name:p.name,slug:p.slug,imageUrl:p.imageUrl,photos,total:photos.length,indexed:photos.filter(x=>x.state==='INDEXED').length};});
  const filtered=items.filter(p=>(p.name+' '+p.slug).toLowerCase().includes(q.toLowerCase()));
  const photos=items.flatMap(p=>p.photos);const indexed=photos.filter(x=>x.state==='INDEXED').length,blocked=photos.filter(x=>x.state==='BLOCKED').length,failed=photos.filter(x=>x.state==='ERROR').length;
  return {products:items.length,readyProducts:items.filter(p=>p.indexed>0).length,completeProducts:items.filter(p=>p.total>0&&p.indexed===p.total).length,images:photos.length,indexed,blocked,failed,pending:photos.length-indexed-blocked-failed,total:filtered.length,items:filtered.slice(offset,offset+30)};
 }
 private async indexInternal(all=false){
  if(!process.env.VISUAL_WORKER_URL)throw new BadRequestException('Chưa cấu hình AI');
  const tasks=this.internalTasks(await this.internalRows()).filter(t=>validImage(t.url));
  const [old,state]=await Promise.all([this.db.inspirationIndex.findMany({where:{listingId:{startsWith:'internal:'}},select:{id:true,vector:true}}),this.setting('internalFailures')]);
  const known=new Set(old.filter(x=>Array.isArray(x.vector)&&x.vector.length).map(x=>x.id));
  const missing=tasks.filter(t=>!known.has(t.id));const errors:Record<string,string>={...(state.errors||{})};
  // Newest products first, untried images before failed images. Each image is attempted at most once per run.
  const batch=[...missing.filter(t=>!errors[t.id]),...missing.filter(t=>!!errors[t.id])].slice(0,all?1000:20);
  this.beginProgress('internalIndex',batch.length);let added=0,failed=0;const failures:{id:string;name:string;reason:string}[]=[];
  for(const t of batch){if(this.stopRequested)break;this.progress!.current=t.name;let error=false;
   try{const f=await this.features(t.url);if(!f.vector)throw Error('Missing vector');await this.db.inspirationIndex.upsert({where:{id:t.id},create:{id:t.id,listingId:t.listingId,imageUrl:t.url,fingerprint:f.fingerprint,vector:f.vector},update:{fingerprint:f.fingerprint,vector:f.vector}});added++;delete errors[t.id];}
   catch(e){error=true;failed++;const reason=this.errorReason(e);errors[t.id]=reason;if(failures.length<100)failures.push({id:t.id,name:t.name,reason});this.log.warn('Internal index '+t.id.slice(0,12)+': '+reason);}
   this.tick(error);await this.putSetting('internalFailures',{errors});
  }
  return {added,failed,remaining:missing.length-added,failures,stopped:this.stopRequested};
 }
 private async detect(b:any){if(!process.env.VISUAL_WORKER_URL)throw new BadRequestException('Chưa cấu hình AI');const range=this.range(b);const from=b?.exactFrom instanceof Date?b.exactFrom:range.from,to=b?.exactTo instanceof Date?b.exactTo:range.to;const rows=await this.internalRows();const tasks=this.internalTasks(rows);const active=new Set(tasks.filter(t=>validImage(t.url)).map(t=>t.id));const index=(await this.db.inspirationIndex.findMany({where:{listingId:{startsWith:'internal:'}}})).filter(x=>active.has(x.id)&&Array.isArray(x.vector));if(!index.length)throw new BadRequestException('Chưa có ảnh nội bộ trong kho AI. Cập nhật kho AI nội bộ trước.');const byId=new Map(rows.map(p=>[p.id,p]));if(b?.all===true&&b?.retry===true)await this.db.inspirationPhoto.updateMany({where:{postedAt:{gte:from,lt:to}},data:{internalAnalyzedAt:null}});const photos=await this.db.inspirationPhoto.findMany({where:{postedAt:{gte:from,lt:to},...(b?.retry===true&&b?.all!==true?{internalAnalyzedAt:{not:null}}:{internalAnalyzedAt:null})},take:b?.all===true?500:20,orderBy:[{internalAnalyzedAt:'asc'},{id:'asc'}]});this.beginProgress('detect',photos.length);let done=0,failed=0;for(const p of photos){if(this.stopRequested)break;if(this.progress)this.progress.current=p.id;const previous=Array.isArray(p.internalCandidates)?p.internalCandidates as any[]:[];if(previous.some(x=>x?.manual===true)){await this.db.inspirationPhoto.update({where:{id:p.id},data:{internalAnalyzedAt:new Date()}});done++;this.tick(false);continue;}let error=false;try{const f=await this.features(p.imageUrl);if(!f.vector)throw Error('Missing vector');const scores=new Map<string,{id:string;score:number;near:boolean;imageUrl:string;name:string;slug:string}>();for(const x of index){const id=x.listingId.slice(9),product=byId.get(id);if(!product)continue;const visual=cosine(f.vector,x.vector as number[]),near=hashDistance(f.fingerprint,x.fingerprint)<=3&&visual>=.85;const score=Math.min(1,near?Math.max(visual,.97):visual);const prev=scores.get(id);if(!prev||score>prev.score)scores.set(id,{id,score,near,imageUrl:x.imageUrl,name:product.name,slug:product.slug});}const candidates=[...scores.values()].sort((a,b)=>b.score-a.score).slice(0,5);await this.db.inspirationPhoto.update({where:{id:p.id},data:{fingerprint:f.fingerprint,internalCandidates:candidates,internalAnalyzedAt:new Date()}});done++;const top=candidates[0],master=top?byId.get(top.id):null;if(b?.autoDraft===true&&top?.near&&master&&codes(p.caption).some(code=>codes([master.slug,master.name,...master.variants.map(v=>v.sku)].join(' ')).includes(code))&&top.score-(candidates[1]?.score||0)>=.12){try{await this.createDraft({photoId:p.id,productId:top.id},true);}catch(e){this.log.warn('Auto draft skipped: '+(e instanceof Error?e.message:'unknown'));}}}catch(e){error=true;failed++;await this.db.inspirationPhoto.update({where:{id:p.id},data:{internalAnalyzedAt:new Date(),internalCandidates:[]}});this.log.warn('Internal detection '+p.id.slice(0,12)+': '+this.errorReason(e));}this.tick(error);}return {done,failed};}
 async discoveries(b:any){const {from,to}=this.range(b);const photos=await this.db.inspirationPhoto.findMany({where:{postedAt:{gte:from,lt:to},internalAnalyzedAt:{not:null}},take:30,skip:Math.max(0,Math.min(100000,Number(b?.offset)||0)),orderBy:[{postedAt:'desc'},{id:'desc'}]});const ids=[...new Set(photos.flatMap(p=>{const c=p.internalCandidates as any[];return Array.isArray(c)&&c[0]?.id?[String(c[0].id)]:[];}))];const listings=await this.db.websiteProduct.findMany({where:{productId:{in:ids}},select:{id:true,productId:true,status:true,colorKey:true,slug:true}});return photos.map(p=>{const c=p.internalCandidates as any[];const top=Array.isArray(c)?c[0]:null;const strong=!!top&&top.score>=.92&&(top.score-(c[1]?.score||0)>=.12);return {...p,strong,existing:top?listings.filter(x=>x.productId===top.id):[]};});}
 async createDraft(b:any,inside=false){if(!inside&&(this.job||this.busy))throw new BadRequestException('Đang xử lý');const p=await this.db.inspirationPhoto.findUnique({where:{id:String(b?.photoId||'')}});if(!p)throw new BadRequestException('Không có ảnh');const candidates=p.internalCandidates as any[];const top=Array.isArray(candidates)?candidates[0]:null;if(!top||top.score<.92||top.score-(candidates[1]?.score||0)<.12||top.id!==b?.productId)throw new BadRequestException('Chưa đủ bằng chứng nhận diện');const product=await this.db.product.findUnique({where:{id:top.id},include:{variants:true,websiteListing:true}});if(!product||product.status!=='ACTIVE'||product.websiteListing.length)throw new BadRequestException('Sản phẩm không còn mới hoặc không hoạt động');if(![product.imageUrl,...product.variants.filter(v=>v.status==='ACTIVE').map(v=>v.imageUrl)].includes(top.imageUrl))throw new BadRequestException('Ảnh tham chiếu đã thay đổi, cần nhận diện lại');const colors=[...new Set(product.variants.filter(v=>v.status==='ACTIVE').map(v=>String(v.color||'').trim().normalize('NFC').toLowerCase()))];if(colors.length!==1)throw new BadRequestException('Có nhiều màu: cần chọn màu thủ công trong module sản phẩm website');if(!product.imageUrl||!validImage(product.imageUrl))throw new BadRequestException('Thiếu ảnh nội bộ hợp lệ');return this.catalog.create({productId:product.id,colorKey:'color:'+colors[0],titleVi:product.name,descriptionVi:p.caption,status:'DRAFT',marketVn:true,marketInternational:false,images:[{url:product.imageUrl}],coverImageUrl:product.imageUrl});}

 async confirmInternalPhoto(id:string,productId:string,colorKey:string,scope:string){
  if(this.job||this.busy)throw new BadRequestException('Đang có tác vụ chạy');
  if(scope!=='photo'&&scope!=='post')throw new BadRequestException('Phạm vi không hợp lệ');
  const photo=await this.db.inspirationPhoto.findUnique({where:{id}});if(!photo)throw new BadRequestException('Không có ảnh');
  const p=await this.masterInfo(productId);const color=p.colors.find(c=>c.key===colorKey);if(!color)throw new BadRequestException('Chọn màu nội bộ hợp lệ');
  const variant=p.variants.find(v=>'color:'+String(v.color||'').trim().normalize('NFC').toLowerCase()===colorKey&&v.imageUrl);
  const candidate={id:p.id,name:p.name,slug:p.slug||'',imageUrl:variant?.imageUrl||p.imageUrl||'',score:1,near:false,manual:true,colorKey:color.key,colorLabel:color.label};
  const result=await this.db.inspirationPhoto.updateMany({where:scope==='post'&&photo.postId?{postId:photo.postId}:{id},data:{internalCandidates:[candidate],internalAnalyzedAt:new Date()}});return {changed:result.count};
 }
 async internalPostInfo(id:string){const photo=await this.db.inspirationPhoto.findUnique({where:{id}});if(!photo)throw new BadRequestException('Không có ảnh');const items=await this.db.inspirationPhoto.findMany({where:photo.postId?{postId:photo.postId}:{id},select:{internalCandidates:true}});const counts=new Map<string,{id:string;name:string;imageUrl:string;votes:number;score:number}>();for(const item of items){const x=Array.isArray(item.internalCandidates)?item.internalCandidates[0] as any:null;if(!x?.id)continue;const old=counts.get(x.id);counts.set(x.id,{id:String(x.id),name:String(x.name||''),imageUrl:String(x.imageUrl||''),votes:(old?.votes||0)+1,score:Math.max(old?.score||0,Number(x.score)||0)});}return {total:items.length,confirmed:items.filter(x=>Array.isArray(x.internalCandidates)&&x.internalCandidates.some((c:any)=>c?.manual&&c?.colorKey)).length,top:[...counts.values()].sort((a,b)=>b.votes-a.votes||b.score-a.score)[0]||null};}

 async masterSearch(q:string){q=q.trim();if(q.length<2)return [];return this.db.product.findMany({where:{status:'ACTIVE',OR:[{name:{contains:q,mode:'insensitive'}},{slug:{contains:q,mode:'insensitive'}},{variants:{some:{sku:{contains:q,mode:'insensitive'}}}}]},take:20,select:{id:true,name:true,slug:true,imageUrl:true,category:true}});}
 async masterInfo(id:string){const p=await this.db.product.findUnique({where:{id},select:{id:true,name:true,slug:true,imageUrl:true,category:true,status:true,variants:{where:{status:'ACTIVE'},select:{color:true,sku:true,imageUrl:true,price:true}},websiteListing:{select:{id:true,colorKey:true,status:true,slug:true,titleVi:true,coverImageUrl:true,websiteCategorySlugs:true,images:{select:{url:true},orderBy:{sortOrder:"asc"}}}}}});if(!p||p.status!=='ACTIVE')throw new BadRequestException('Sản phẩm nội bộ không hoạt động');const colors=[...new Map<string,string>(p.variants.map(v=>['color:'+String(v.color||'').trim().normalize('NFC').toLowerCase(),String(v.color||'').trim()])).entries()].map(([key,label])=>({key,label:label||'Không phân màu',existing:p.websiteListing.some(w=>w.colorKey===key||!w.colorKey)}));return {...p,colors};}
 async postReview(b:any){
  const {from,to}=this.range(b);const photos=await this.db.inspirationPhoto.findMany({where:{postedAt:{gte:from,lt:to}},select:{id:true,postId:true,imageUrl:true,caption:true,postedAt:true,permalink:true,fingerprint:true,internalCandidates:true,internalAnalyzedAt:true},take:10001,orderBy:[{postedAt:'desc'},{id:'asc'}]});
  if(photos.length>10000)throw new BadRequestException('Khoảng ngày có hơn 10.000 ảnh. Chọn từng tháng để duyệt.');
  const grouped=new Map<string,typeof photos>();for(const p of photos){const g=grouped.get(p.postId)||[];g.push(p);grouped.set(p.postId,g);}
  type Match={id:string;name:string;slug:string;imageUrl:string;score:number;near:boolean;votes:number;strongVotes:number};
  const posts=[...grouped].map(([postId,items])=>{const head=items[0];const scores=new Map<string,Match>();for(const p of items){const c=Array.isArray(p.internalCandidates)&&(p.internalAnalyzedAt||(p.internalCandidates as any[]).some(x=>x?.manual===true))?p.internalCandidates as any[]:[];for(const [i,x] of c.entries()){if(!x?.id||typeof x.score!=='number')continue;const old=scores.get(x.id);const strong=i===0&&x.score>=.92&&x.score-(c[1]?.score||0)>=.10;const candidate={id:String(x.id),name:String(x.name||''),slug:String(x.slug||''),imageUrl:String(x.imageUrl||''),score:x.score,near:x.near===true,votes:(old?.votes||0)+(i===0?1:0),strongVotes:(old?.strongVotes||0)+(strong?1:0)};scores.set(x.id,old&&old.score>x.score?{...old,votes:candidate.votes,strongVotes:candidate.strongVotes}:candidate);}}
   const matches=[...scores.values()].sort((x,y)=>y.strongVotes-x.strongVotes||y.score-x.score||y.votes-x.votes).slice(0,5);const strong=matches.filter(x=>x.strongVotes>0);const top=matches[0];const suggested=strong.length===1?strong[0].id:null;const lines=head.caption.replace(/\r\n/g,'\n').split('\n');const first=lines.findIndex(x=>x.trim());const title=first>=0?lines[first].trim():'';const description=first>=0?lines.slice(first+1).join('\n').trim():'';
   const confirmed=items.map(p=>Array.isArray(p.internalCandidates)?(p.internalCandidates as any[]).find(x=>x?.manual&&x?.colorKey):null);const firstConfirmed=confirmed[0];const confirmedMapping=firstConfirmed&&confirmed.every(x=>x?.id===firstConfirmed.id&&x?.colorKey===firstConfirmed.colorKey)?{productId:String(firstConfirmed.id),colorKey:String(firstConfirmed.colorKey)}:null;return {confirmedMapping,postId,postedAt:head.postedAt,permalink:head.permalink,title,description,caption:head.caption,photos:items.map(p=>({id:p.id,url:p.imageUrl,fingerprint:p.fingerprint})),analyzed:items.filter(p=>p.internalAnalyzedAt).length,matches,suggested,conflict:strong.length>1,topId:top?.id||null};});
  const ids=[...new Set(posts.flatMap(p=>p.matches.map(x=>x.id)))];const products=ids.length?await this.db.product.findMany({where:{id:{in:ids},status:'ACTIVE'},select:{id:true,websiteListing:{select:{id:true,status:true,colorKey:true,slug:true}}}}):[];const active=new Map(products.map(p=>[p.id,p.websiteListing]));
  const keys=posts.map(p=>'inspiration.v7.postReview:'+sha(p.postId));const marks=keys.length?await this.db.systemSetting.findMany({where:{key:{in:keys}}}):[];const marked=new Map(marks.map(x=>[x.key,x.value as any]));
  const listingIds=[...new Set<string>(marks.map(x=>(x.value as any)?.listingId).filter((x):x is string=>typeof x==='string'&&!!x))];
  const actual=listingIds.length?await this.db.websiteProduct.findMany({where:{id:{in:listingIds}},select:{id:true,productId:true,colorKey:true,status:true,slug:true,titleVi:true,marketVn:true,product:{select:{id:true,name:true,slug:true,imageUrl:true,variants:{where:{status:'ACTIVE'},select:{color:true,imageUrl:true}}}},images:{select:{url:true},orderBy:{sortOrder:'asc'}},_count:{select:{images:true}}}}):[];
  const actualById=new Map(actual.map(x=>[x.id,x]));
  const hdRows=listingIds.length?await this.db.systemSetting.findMany({where:{key:{in:listingIds.map(id=>'inspiration.v7.postHD:'+sha(id))}}}):[];
  const hdByKey=new Map(hdRows.map(x=>[x.key,x.value as any]));
  const reviewFor=(postId:string)=>{const mark=marked.get('inspiration.v7.postReview:'+sha(postId));if(!mark)return null;const listing=actualById.get(String(mark.listingId));if(!listing)return {...mark,listing:null,hd:null};const stored=hdByKey.get('inspiration.v7.postHD:'+sha(listing.id));const dimensions=Array.isArray(mark.dimensions)?mark.dimensions:[];const previous=dimensions.length&&dimensions.length===listing._count.images?{status:'SUCCESS',count:dimensions.length,dimensions,at:mark.at,urls:mark.urls}:null;const hd=stored||previous;const stale=hd?.status==='SUCCESS'&&(hd.count!==listing._count.images||Array.isArray(hd.urls)&&(hd.urls.length!==listing.images.length||hd.urls.some((url:string,i:number)=>url!==listing.images[i]?.url)));const {images,_count,product,...info}=listing;const {variants,...master}=product;const variant=variants.find(v=>'color:'+String(v.color||'').trim().normalize('NFC').toLowerCase()===listing.colorKey&&v.imageUrl);return {...mark,listing:{...info,product:{...master,imageUrl:variant?.imageUrl||master.imageUrl},imageCount:_count.images},hd:stale?{...hd,status:'STALE'}:hd};};
  const groups=new Map<string,typeof posts>();const fingerprints=new Map<string,string>();const parent=new Map<string,string>();const find=(id:string):string=>{let p=parent.get(id);while(p&&p!==id){id=p;p=parent.get(id);}return id;};const union=(x:string,y:string)=>{const a=find(x),b=find(y);if(a!==b)parent.set(a,b);};const productPost=new Map<string,string>();
  for(const p of posts){if(p.suggested){const other=productPost.get(p.suggested);if(other)union(p.postId,other);else productPost.set(p.suggested,p.postId);}for(const x of p.photos){for(const key of ['url:'+x.url,...(x.fingerprint?['hash:'+x.fingerprint]:[])]){const other=fingerprints.get(key);if(other)union(p.postId,other);else fingerprints.set(key,p.postId);}}}
  for(const p of posts){const k=find(p.postId);const g=groups.get(k)||[];g.push(p);groups.set(k,g);}
  const q=String(b?.q||'').trim().toLowerCase();const filter=String(b?.filter||'ALL');const result=[...groups].map(([id,items])=>({id,duplicate:items.length>1,posts:items.map(p=>({...p,suggested:p.suggested&&active.has(p.suggested)?p.suggested:null,existing:p.topId?active.get(p.topId)||[]:[],review:reviewFor(p.postId)}))})).filter(g=>g.posts.some(p=>(!q||[p.caption,p.review?.listing?.product?.name,p.review?.listing?.product?.slug,p.review?.listing?.titleVi,...p.matches.map(x=>x.name+' '+x.slug)].join(' ').toLowerCase().includes(q))&&(filter==='ALL'||filter==='DUPLICATE'&&g.duplicate||filter==='PENDING'&&!p.review||filter==='DONE'&&!!p.review||filter==='UNMATCHED'&&!p.suggested||filter==='HD_PENDING'&&!!p.review?.listing&&(!p.review.hd||p.review.hd.status==='STALE')||filter==='HD_DONE'&&p.review?.hd?.status==='SUCCESS'||filter==='HD_ERROR'&&p.review?.hd?.status==='ERROR')));
  const offset=Math.max(0,Math.min(100000,Math.floor(Number(b?.offset)||0)));return {total:result.length,posts:posts.length,photos:photos.length,items:result.slice(offset,offset+([20,50,100,200].includes(Number(b?.limit))?Number(b.limit):50))};
 }
 private async facebookPhotoSources(postId:string){
  if(!/^[0-9_]+$/.test(postId))throw new BadRequestException('Post ID không hợp lệ');
  const {page}=this.config();const post=await this.graph(postId,{fields:'attachments{media_type,media,target,subattachments.limit(100){media_type,media,target}}'});
  const collect=(a:any):any[]=>a?.subattachments?.data?.length?a.subattachments.data.flatMap(collect):[a];
  const map=new Map<string,string>();for(const a of (post.attachments?.data||[]).flatMap(collect)){const url=a?.media?.image?.src;const target=String(a?.target?.id||'');if(a.media_type!=='photo'||typeof url!=='string'||!validImage(url)||!/^\d+$/.test(target))continue;map.set(sha(page+'|'+postId+'|'+target),target);map.set(sha(page+'|'+postId+'|'+new URL(url).pathname),target);}
  return map;
 }
 private async saveFacebookImage(photo:{id:string;postId:string},uploaded:string[],cache:Map<string,Map<string,string>>){
  let map=cache.get(photo.postId);if(!map){map=await this.facebookPhotoSources(photo.postId);cache.set(photo.postId,map);}
  const target=map.get(photo.id);if(!target)throw new BadRequestException('Không xác định được Photo ID Facebook: '+photo.id.slice(0,12));
  const result=await this.graph(target,{fields:'images'});const choices=(Array.isArray(result.images)?result.images:[]).filter((x:any)=>typeof x.source==='string'&&validImage(x.source)&&Number(x.width)>0&&Number(x.height)>0).sort((a:any,b:any)=>b.width*b.height-a.width*a.height);
  if(!choices.length)throw new BadRequestException('Facebook không cung cấp ảnh độ phân giải đầy đủ cho '+target);
  const data=await this.bytes(choices[0].source);const meta=await sharp(data,{limitInputPixels:25000000}).metadata();if(!meta.width||!meta.height)throw new BadRequestException('Không đọc được kích thước ảnh Facebook');
  const saved=await new Promise<string>((resolve,reject)=>{const stream=cloudinary.uploader.upload_stream({folder:'the1970/facebook-products',resource_type:'image'},(error,result)=>{if(error||!result?.secure_url)reject(error||new Error('Cloudinary không trả URL'));else{uploaded.push(result.public_id);if(result.width!==meta.width||result.height!==meta.height){reject(new Error('Cloudinary thay đổi kích thước ảnh'));return;}resolve(result.secure_url);}});stream.on('error',reject);stream.end(data);});return {url:saved,width:meta.width,height:meta.height,digest:await this.galleryDigest(data)};
 }
 private async repairPostImages(r:any,uploaded:string[]){
  const postId=String(r.postId||'');const mark=await this.db.systemSetting.findUnique({where:{key:'inspiration.v7.postReview:'+sha(postId)}});const v=mark?.value as any;if(!v?.listingId)throw new BadRequestException('Không tìm thấy sản phẩm đã chuyển');
  const row=await this.db.websiteProduct.findUnique({where:{id:String(v.listingId)}});if(!row||row.productId!==v.productId||row.colorKey!==v.colorKey)throw new BadRequestException('Liên kết sản phẩm đã thay đổi');
  if((await this.setting("postHD:"+sha(row.id))).merged===true)throw new BadRequestException("Bộ ảnh đã được gộp từ nhiều nguồn. Sửa ảnh tại Sản phẩm website để không mất ảnh.");
  const postIds=Array.isArray(v.postIds)?v.postIds.map(String):[postId];const source=await this.db.inspirationPhoto.findMany({where:{postId:{in:postIds}},orderBy:[{postedAt:'desc'},{id:'asc'}]});const byId=new Map(source.map(p=>[p.id,p]));const ids=Array.isArray(v.photoIds)&&v.photoIds.length?v.photoIds.map(String):source.map(p=>p.id);if(!ids.length||ids.length>40||ids.some((id:string)=>!byId.has(id)))throw new BadRequestException('Bộ ảnh nguồn không hợp lệ hoặc vượt 40 ảnh');
  const cache=new Map<string,Map<string,string>>();const dimensions:any[]=[];const images: { url: string; altVi: string; sortOrder: number }[] = [];for(const id of ids){if(this.stopRequested)throw new BadRequestException('Đã dừng trước khi cập nhật');if(this.progress)this.progress.current=row.titleVi+' · tải ảnh '+(images.length+1)+'/'+ids.length;const saved=await this.saveFacebookImage(byId.get(id)!,uploaded,cache);dimensions.push({id,width:saved.width,height:saved.height});images.push({url:saved.url,altVi:row.titleVi,sortOrder:images.length});}
  if(this.stopRequested)throw new BadRequestException('Đã dừng trước khi cập nhật');await this.catalog.update(row.id,{images,coverImageUrl:images[0].url});return {listingId:row.id,count:images.length,dimensions,urls:images.map(x=>x.url)};
 }
 private async galleryDigest(data:Buffer){const pixels=await sharp(data,{limitInputPixels:25000000}).rotate().resize(160,160,{fit:'fill'}).removeAlpha().toColourspace('srgb').raw().toBuffer();return createHash('sha256').update(pixels).digest('hex');}
 private async mergeExistingImages(id:string,productId:string,colorKey:string,r:any,selected:string[],source:Map<string,{id:string;postId:string}>,uploaded:string[],title:string,description:string,keys:string[],mark:any){
  const row=await this.db.websiteProduct.findUnique({where:{id},include:{images:{orderBy:{sortOrder:'asc'}}}});
  if(!row||row.productId!==productId||row.colorKey!==colorKey)throw new BadRequestException('Chỉ bổ sung ảnh khi bài website đúng mã và màu. Bài cũ gộp mọi màu cần tách màu trước.');
  const mode=r.existingMode;if(mode!=='append'&&mode!=='replace')throw new BadRequestException('Chế độ cập nhật ảnh không hợp lệ');
  const images:{url:string;altVi:string|null;altEn:string|null;sortOrder:number}[]=mode==='append'?row.images.map(x=>({url:x.url,altVi:x.altVi,altEn:x.altEn,sortOrder:x.sortOrder})):[];
  const seen=new Map<string,string>();const cache=new Map<string,Map<string,string>>();const dimensions:{id:string;width:number;height:number}[]=[];let cover:string|undefined;let duplicates=0;
  // Do not delete visually similar images: compare normalized decoded pixels only.
  for(const x of images){if(this.stopRequested)throw new BadRequestException('Đã dừng');try{seen.set(await this.galleryDigest(await this.bytes(x.url)),x.url);}catch{throw new BadRequestException('Không đọc được ảnh website hiện tại để kiểm tra trùng. Kiểm tra URL ảnh trước khi gộp.');}}
  for(const id of selected){if(this.stopRequested)throw new BadRequestException('Đã dừng');if(this.progress)this.progress.current=title+' · tải ảnh '+(dimensions.length+1)+'/'+selected.length;const saved=await this.saveFacebookImage(source.get(id)!,uploaded,cache);const duplicate=seen.get(saved.digest);if(!cover)cover=duplicate||saved.url;if(duplicate){duplicates++;const asset=uploaded[uploaded.length-1];await cloudinary.uploader.destroy(asset,{resource_type:'image'});uploaded.pop();}else{seen.set(saved.digest,saved.url);images.push({url:saved.url,altVi:title,altEn:null,sortOrder:images.length});}dimensions.push({id,width:saved.width,height:saved.height});}
  if(!images.length||images.length>40)throw new BadRequestException('Bộ ảnh sau gộp phải có từ 1 đến 40 ảnh. Bỏ bớt ảnh trước khi lưu.');
  const urls=images.map(x=>x.url);const nextCover=r.changeCover===true||mode==='replace'?(cover||urls[0]):row.coverImageUrl||urls[0];const at=new Date().toISOString();
  if(this.stopRequested)throw new BadRequestException('Đã dừng');
  await this.db.$transaction(async tx=>{
   const locked=await tx.websiteProduct.updateMany({where:{id,productId,colorKey,updatedAt:row.updatedAt},data:{coverImageUrl:nextCover,...(r.changeContent===true?{titleVi:title,descriptionVi:description}:{}),updatedAt:new Date()}});if(locked.count!==1)throw new BadRequestException('Sản phẩm vừa được chỉnh sửa ở nơi khác. Tải lại và thử lại.');
   await tx.websiteProductImage.deleteMany({where:{websiteProductId:id}});await tx.websiteProductImage.createMany({data:images.map((x,i)=>({...x,sortOrder:i,websiteProductId:id}))});
   const hd={status:'SUCCESS',merged:true,count:images.length,newCount:dimensions.length-duplicates,duplicates,dimensions,urls,at};const key='inspiration.v7.postHD:'+sha(id);await tx.systemSetting.upsert({where:{key},create:{key,value:hd},update:{value:hd}});
   for(const key of keys)await tx.systemSetting.create({data:{key,value:{...mark,linkOnly:true,existingMode:mode,merged:true}}});
  });return {listingId:id,count:images.length,dimensions,duplicates,merged:true};
 }
 private async convertPosts(b:any){
  const requests=Array.isArray(b?.items)?b.items:[b];if(!requests.length||requests.length>20)throw new BadRequestException('Tối đa 20 sản phẩm mỗi lượt');let done=0,failed=0;const convertedPostIds:string[]=[];const imageResults:any[]=[];const failures:{id:string;reason:string}[]=[];this.beginProgress('postConvert',requests.length);
  for(const r of requests){if(this.stopRequested)break;const postId=String(r?.postId||'');const uploaded:string[]=[];let created=false;let repairListingId:string|undefined;try{
   if(r?.repair===true){const mark=await this.setting('postReview:'+sha(postId));if(mark.linkOnly===true)throw new BadRequestException('Bài chỉ liên kết sản phẩm có sẵn; chỉnh ảnh tại Sản phẩm website');repairListingId=typeof mark.listingId==='string'?mark.listingId:undefined;const result=await this.repairPostImages(r,uploaded);created=true;const saved=await this.db.websiteProductImage.findMany({where:{websiteProductId:result.listingId},orderBy:{sortOrder:'asc'},select:{url:true}});const count=saved.length;if(count!==result.count||saved.some((x,i)=>x.url!==result.urls[i]))throw new BadRequestException('Bộ ảnh cập nhật không khớp: '+count+'/'+result.count);await this.putSetting('postHD:'+sha(result.listingId),{status:'SUCCESS',count,dimensions:result.dimensions,urls:result.urls,at:new Date().toISOString()});imageResults.push({postId,...result});done++;this.tick(false);continue;}
   const postIds=[...new Set([postId,...(Array.isArray(r?.mergePostIds)?r.mergePostIds.map(String):[])])];if(!postId||postIds.length>20||postIds.some(x=>!x||x.length>200))throw new BadRequestException('Bài viết không hợp lệ');
   const keys=postIds.map(id=>'inspiration.v7.postReview:'+sha(id));if(await this.db.systemSetting.count({where:{key:{in:keys}}}))throw new BadRequestException('Có bài đã được chuyển thành sản phẩm. Kiểm tra danh sách đã duyệt.');
   const master=await this.masterInfo(String(r?.productId||''));const color=master.colors.find(x=>x.key===r?.colorKey);if(!color||color.existing&&r?.linkExisting!==true)throw new BadRequestException('Màu chưa chọn hoặc đã có bài đăng website');
   const title=String(r?.title||'').trim().replace(/^\*+\s*|\s*\*+$/g,'').trim(),description=String(r?.description||'').trim();if(!title||title.length>500||description.length>50000)throw new BadRequestException('Tiêu đề hoặc nội dung không hợp lệ');
   const source=await this.db.inspirationPhoto.findMany({where:{postId:{in:postIds}},orderBy:[{postedAt:'desc'},{id:'asc'}]});if(postIds.some(id=>!source.some(p=>p.postId===id)))throw new BadRequestException('Thiếu bài Facebook trong thư viện');const selected=Array.isArray(r?.photoIds)?[...new Set<string>(r.photoIds.map(String))]:[];if(!selected.length||selected.length>40)throw new BadRequestException('Chọn từ 1 đến 40 ảnh');const byId=new Map(source.map(p=>[p.id,p]));if(selected.some(id=>!byId.has(id)))throw new BadRequestException('Ảnh không thuộc bài đã chọn');
   const categories=Array.isArray(r?.categories)?[...new Set<string>(r.categories.map(String))]:[];const publish=r?.publish===true;if(publish&&!categories.length&&r?.linkExisting!==true)throw new BadRequestException('Chọn danh mục website trước khi xuất bản');
   if(!r?.confirmed)throw new BadRequestException('Chưa xác nhận liên kết mã nội bộ');
   if(r?.linkExisting===true){
    const existing=master.websiteListing.find(w=>w.colorKey===color.key)||master.websiteListing.find(w=>!w.colorKey);
    if(!existing)throw new BadRequestException('Không tìm thấy bài website hiện có cho màu này');
    const candidate={id:master.id,name:master.name,slug:master.slug||'',imageUrl:master.imageUrl||'',score:1,manual:true,colorKey:color.key,colorLabel:color.label};
    const mark={listingId:existing.id,productId:master.id,colorKey:color.key,status:existing.status,at:new Date().toISOString(),postIds,photoIds:selected,linkOnly:true};
    const updates=selected.map(id=>this.db.inspirationPhoto.update({where:{id},data:{internalCandidates:[candidate],internalAnalyzedAt:new Date(),...(existing.status==='PUBLISHED'&&r?.linkInspiration===true?{approvedIds:[...new Set([...byId.get(id)!.approvedIds,existing.id])]}:{})}}));
    if(r.existingMode==='append'||r.existingMode==='replace'){const result=await this.mergeExistingImages(existing.id,master.id,color.key,r,selected,byId,uploaded,title,description,keys,mark);created=true;imageResults.push({postId,...result});try{await this.db.$transaction(updates);}catch{this.log.warn('Merged gallery saved; Inspiration mapping failed');}}
    else await this.db.$transaction([...keys.map(key=>this.db.systemSetting.create({data:{key,value:mark}})),...updates]);
    convertedPostIds.push(...postIds);done++;this.tick(false);continue;
   }
   this.progress!.current=title;const images:{url:string;altVi:string;sortOrder:number}[]=[];const cache=new Map<string,Map<string,string>>();const dimensions:any[]=[];for(const id of selected){if(this.stopRequested)throw new BadRequestException('Đã dừng trước khi tạo sản phẩm');const p=byId.get(id)!;const saved=await this.saveFacebookImage(p,uploaded,cache);images.push({url:saved.url,altVi:title,sortOrder:images.length});dimensions.push({id,width:saved.width,height:saved.height});}if(images.length!==selected.length)throw new BadRequestException('Thiếu ảnh đã chọn');
   if(this.stopRequested)throw new BadRequestException('Đã dừng trước khi tạo sản phẩm');const row=await this.catalog.create({productId:master.id,colorKey:color.key,titleVi:title,slug:title.normalize('NFKC')+' '+master.slug+' '+color.label,descriptionVi:description,status:'DRAFT',marketVn:true,marketInternational:false,websiteCategorySlugs:categories,launchDate:new Date(+source.find(p=>p.postId===postId)!.postedAt+7*3600000).toISOString().slice(0,10),images,coverImageUrl:images[0].url});created=true;
   const count=await this.db.websiteProductImage.count({where:{websiteProductId:row.id}});if(count!==selected.length)throw new BadRequestException('Số ảnh lưu không khớp: '+count+'/'+selected.length);imageResults.push({postId,listingId:row.id,count,dimensions});
   if(publish)await this.catalog.update(row.id,{status:'PUBLISHED'});
   await this.db.$transaction(keys.map(key=>this.db.systemSetting.create({data:{key,value:{listingId:row.id,productId:master.id,colorKey:color.key,status:publish?'PUBLISHED':'DRAFT',at:new Date().toISOString(),postIds,photoIds:selected,dimensions,urls:images.map(x=>x.url)}}})));convertedPostIds.push(...postIds);done++;
   try{const candidate={id:master.id,name:master.name,slug:master.slug||'',imageUrl:master.imageUrl||'',score:1,manual:true,colorKey:color.key,colorLabel:color.label};
    await this.db.$transaction(selected.map(id=>{const photo=byId.get(id)!;return this.db.inspirationPhoto.update({where:{id},data:{internalCandidates:[candidate],internalAnalyzedAt:new Date(),...(publish&&r?.linkInspiration===true?{approvedIds:[...new Set([...photo.approvedIds,row.id])]}:{})}});}));
   }catch(e){this.log.warn('Post converted but Inspiration mapping failed: '+(e instanceof Error?e.name:'unknown'));}
   this.tick(false);
  }catch(e){if(repairListingId){try{if(!(await this.setting('postHD:'+sha(repairListingId))).merged)await this.putSetting('postHD:'+sha(repairListingId),{status:'ERROR',at:new Date().toISOString(),reason:e instanceof BadRequestException?e.message:'Không tải/lưu được ảnh; kiểm tra Facebook và Cloudinary'});}catch{this.log.warn('Không lưu được trạng thái cập nhật HD');}}if(!created)await Promise.allSettled(uploaded.map(id=>cloudinary.uploader.destroy(id,{resource_type:'image'})));failed++;failures.push({id:postId,reason:created?'Đã tạo sản phẩm nhưng chưa hoàn tất: '+(e instanceof BadRequestException?e.message:'kiểm tra Sản phẩm website'):e instanceof BadRequestException?e.message:'Không tải/lưu được ảnh hoặc sản phẩm; kiểm tra URL Facebook và Cloudinary'});this.tick(true);}}
  return {done,failed,failures,convertedPostIds,imageResults,remaining:requests.length-done-failed};
 }
 async sample(b:any){const {from,to}=this.range(b);const n=[10,20,50,100].includes(Number(b?.count))?Number(b.count):20;const ids=await this.db.$queryRaw<{id:string}[]>`SELECT id FROM "InspirationPhoto" WHERE "postedAt">=${from} AND "postedAt"<${to} AND status IN ('REVIEW','APPROVED') ORDER BY random() LIMIT ${n}`;return this.db.inspirationPhoto.findMany({where:{id:{in:ids.map(x=>x.id)}}});}
 async bulk(b:any,hide=false,inside=false){if(!inside&&(this.job||this.busy))throw new BadRequestException('Đang xử lý');const range=this.range(b);const from=b?.exactFrom instanceof Date?b.exactFrom:range.from,to=b?.exactTo instanceof Date?b.exactTo:range.to;if(hide){const x=await this.db.inspirationPhoto.updateMany({where:{postedAt:{gte:from,lt:to},visible:true,status:'APPROVED'},data:{visible:false}});return {changed:x.count};}const rows=await this.listings();const allowed=new Set(rows.map(x=>x.id));let changed=0,cursor:string|undefined;for(;;){if(this.stopRequested&&inside)break;const photos=await this.db.inspirationPhoto.findMany({where:{postedAt:{gte:from,lt:to},status:{in:b?.pending===true?['REVIEW','PENDING']:['REVIEW']},...(cursor?{id:{gt:cursor}}:{})},take:100,orderBy:{id:'asc'}});if(!photos.length)break;for(const p of photos){if(this.stopRequested&&inside)break;const c=Array.isArray(p.candidates)?p.candidates as any[]:[];const top=c[0];const manualIds=p.approvedIds.filter(id=>allowed.has(id));const ids=manualIds.length?manualIds:p.status==='REVIEW'&&b?.link===true&&top&&allowed.has(top.id)&&top.score>=.92&&top.score-(c[1]?.score||0)>=.12?[top.id]:[];if(!ids.length&&b?.unmatched!==true&&!(p.status==='PENDING'&&b?.pending===true))continue;const r=await this.db.inspirationPhoto.updateMany({where:{id:p.id,status:p.status},data:{status:'APPROVED',visible:true,approvedIds:ids}});changed+=r.count;}cursor=photos[photos.length-1].id;}return {changed};}


 async timeline(){const rows=await this.db.$queryRaw<{month:string;total:bigint;posts:bigint;internalAnalyzed:bigint;analyzed:bigint;published:bigint;errors:bigint}[]>`SELECT to_char("postedAt"+interval '7 hours','YYYY-MM') AS month,count(*) AS total,count(DISTINCT "postId") AS posts,count(*) FILTER (WHERE "internalAnalyzedAt" IS NOT NULL) AS "internalAnalyzed",count(*) FILTER (WHERE status IN ('REVIEW','APPROVED')) AS analyzed,count(*) FILTER (WHERE visible=true AND status='APPROVED') AS published,count(*) FILTER (WHERE status='ERROR') AS errors FROM "InspirationPhoto" GROUP BY 1 ORDER BY 1 DESC`;return rows.map(x=>({month:x.month,total:Number(x.total),posts:Number(x.posts),internalAnalyzed:Number(x.internalAnalyzed),analyzed:Number(x.analyzed),published:Number(x.published),errors:Number(x.errors)}));}
 async status(){const [total,publicCount,pending,review,errors,indexed]=await Promise.all([this.db.inspirationPhoto.count(),this.db.inspirationPhoto.count({where:{visible:true,status:'APPROVED'}}),this.db.inspirationPhoto.count({where:{status:'PENDING'}}),this.db.inspirationPhoto.count({where:{status:'REVIEW'}}),this.db.inspirationPhoto.count({where:{status:'ERROR'}}),this.activeIndexCount()]);return {counts:{total,publicCount,pending,review,errors,indexed},configured:!!(process.env.FB_PAGE_ID&&process.env.FB_PAGE_ACCESS_TOKEN&&process.env.FB_GRAPH_VERSION),ai:!!process.env.VISUAL_WORKER_URL,busy:this.busy||!!this.job,job:this.job,progress:this.progress,stopRequested:this.stopRequested,lastResult:this.lastResult,lastError:this.lastError};}
 async appearance(publicOnly=false){const row=await this.db.websiteHomepage.findUnique({where:{market:'INSPIRATION:GLOBAL'}});return normalize(publicOnly?row?.publishedConfig:row?.draftConfig);}
 async saveAppearance(input:unknown,publish:boolean){const config=normalize(input);await this.db.websiteHomepage.upsert({where:{market:'INSPIRATION:GLOBAL'},create:{market:'INSPIRATION:GLOBAL',draftConfig:config,...(publish?{publishedConfig:config,publishedAt:new Date()}: {})},update:{draftConfig:config,...(publish?{publishedConfig:config,publishedAt:new Date()}: {})}});return config;}
 async searchProducts(query:string){const q=query.trim().toLowerCase();if(q.length<2)return [];const rows=await this.listings();return rows.filter(p=>[p.name,p.slug,p.titleVi,p.titleEn,...p.variants.map(v=>v.sku)].join(' ').toLowerCase().includes(q)).slice(0,20).map(p=>({id:p.id,name:p.name,imageUrl:p.imageUrl,slug:p.slug}));}
 async adminList(offset:number,limit=30,filter='ALL'){const take=[30,50,100,200,500].includes(limit)?limit:30;const where=filter==='PUBLIC'?{visible:true}:['PENDING','REVIEW','ERROR','APPROVED'].includes(filter)?{status:filter}:{};return this.db.inspirationPhoto.findMany({where,take,skip:offset,orderBy:[{postedAt:'desc'},{id:'desc'}]});}
 async libraryCount(filter='ALL'){const where=filter==='PUBLIC'?{visible:true}:['PENDING','REVIEW','ERROR','APPROVED'].includes(filter)?{status:filter}:{};return {total:await this.db.inspirationPhoto.count({where})};}
 async approve(id:string,ids:unknown,visible:unknown){if(this.job||this.busy)throw new BadRequestException('Đang có tác vụ chạy');if(!Array.isArray(ids)||ids.length>20||ids.some(x=>typeof x!=='string')||typeof visible!=='boolean')throw new BadRequestException('Dữ liệu không hợp lệ');const rows=await this.listings();if(visible&&ids.some(x=>!rows.some(p=>p.id===x)))throw new BadRequestException('Sản phẩm không còn xuất bản');return this.db.inspirationPhoto.update({where:{id},data:{approvedIds:ids,visible,status:'APPROVED'}});}
 async retry(id:string){return this.start('one',id);}
 async publicPosts(offset:number,market:'VN'|'INTERNATIONAL'){
 const where={visible:true,status:'APPROVED' as const};
 const heads=await this.db.inspirationPhoto.groupBy({by:['postId'],where,_max:{postedAt:true},orderBy:[{_max:{postedAt:'desc'}},{postId:'desc'}],skip:offset,take:13});
 const page=heads.slice(0,12);const [photos,rows]=await Promise.all([this.db.inspirationPhoto.findMany({where:{...where,postId:{in:page.map(x=>x.postId)}},orderBy:[{postedAt:'desc'},{id:'asc'}]}),this.catalog.publicList(market)]);
 const listings=new Map(rows.map(x=>[x.id,x]));
 const confirmed=new Map<string,string[]>();for(const row of rows){if(!row.productId||!row.colorKey)continue;const key=JSON.stringify([row.productId,row.colorKey]);confirmed.set(key,[...(confirmed.get(key)||[]),row.id]);}
 return {more:heads.length>12,nextOffset:offset+page.length,posts:page.map(h=>{const items=photos.filter(p=>p.postId===h.postId);const ids=[...new Set(items.flatMap(p=>{const candidates=Array.isArray(p.internalCandidates)?p.internalCandidates:[];const manual=candidates.find((c:any)=>c?.manual===true&&typeof c.id==='string'&&typeof c.colorKey==='string'&&c.colorKey);if(!manual||typeof manual!=='object'||Array.isArray(manual))return p.approvedIds;const m=manual as {id?:string;colorKey?:string};const matches=confirmed.get(JSON.stringify([m.id,m.colorKey]))||[];return [...p.approvedIds,...(matches.length===1?matches:[])];}))];return {id:h.postId,postedAt:h._max.postedAt,caption:items.find(p=>p.caption)?.caption||'',photos:items.map(p=>({id:p.id,url:p.imageUrl})),products:ids.flatMap(id=>{const x=listings.get(id);return x?[{id:x.id,name:x.name,slug:x.slug,imageUrl:x.imageUrl,variants:market==='VN'?x.variants.map(v=>({id:v.id,color:v.color,size:v.size,price:v.price,available:v.stock>0})):[]}]:[];})};})};
 }
 async publicList(offset:number,market:'VN'|'INTERNATIONAL'){const [photos,rows]=await Promise.all([this.db.inspirationPhoto.findMany({where:{visible:true,status:'APPROVED'},take:24,skip:offset,orderBy:[{postedAt:'desc'},{id:'desc'}]}),this.catalog.publicList(market)]);const m=new Map(rows.map(p=>[p.id,p]));return photos.map(p=>({id:p.id,postId:p.postId,imageUrl:p.imageUrl,caption:p.caption,permalink:p.permalink,products:p.approvedIds.flatMap(id=>{const x=m.get(id);return x?[{id:x.id,name:x.name,slug:x.slug,imageUrl:x.imageUrl,available:x.variants.some(v=>v.stock>0),priceVnd:market==='VN'?(x.variants.map(v=>Number(v.price)).filter(v=>Number.isFinite(v)&&v>0).sort((a,b)=>a-b)[0]??null):null}]:[];})}));}
}
