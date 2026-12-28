import { S3Client, HeadObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';
import sharp = require('sharp');

type Config = { account:string; access:string; secret:string; bucket:string; base:string };
const keyFor = (id:string) => {
 if (!/^[a-f0-9]{64}$/.test(id)) throw new Error('Invalid photo id');
 return 'social/facebook/'+id;
};
export function isFacebookImageUrl(value:string) {
 try {
  const u=new URL(value);
  return u.protocol==='https:'&&!u.username&&!u.password&&(!u.port||u.port==='443')&&['fbcdn.net','fbsbx.com'].some(h=>u.hostname===h||u.hostname.endsWith('.'+h));
 } catch {return false;}
}
function publicBase() {
 try {
  const u=new URL(process.env.R2_SOCIAL_PUBLIC_BASE_URL||'');
  if(u.protocol!=='https:'||u.username||u.password||u.port||u.search||u.hash)return '';
  return u.href.replace(/\/+$/,'');
 }catch{return '';}
}
export function isStoredSocialImage(value:string) {
 const base=publicBase();
 return !!base&&value.startsWith(base+'/social/facebook/')&&/^[a-f0-9]{64}$/.test(value.slice((base+'/social/facebook/').length));
}
export function socialStorageConfig():Config|null {
 const account=process.env.R2_SOCIAL_ACCOUNT_ID||process.env.R2_ACCOUNT_ID||'';
 const ownAccess=process.env.R2_SOCIAL_ACCESS_KEY_ID,ownSecret=process.env.R2_SOCIAL_SECRET_ACCESS_KEY;
 // Never combine one dedicated credential with one shared credential.
 if(Boolean(ownAccess)!==Boolean(ownSecret))return null;
 const access=ownAccess||process.env.R2_ACCESS_KEY_ID||'',secret=ownSecret||process.env.R2_SECRET_ACCESS_KEY||'';
 const bucket=process.env.R2_SOCIAL_BUCKET||'',base=publicBase();
 if(!/^[a-f0-9]{32}$/i.test(account)||!access||!secret||!bucket||!base||bucket===process.env.R2_MUSIC_BUCKET||bucket===process.env.R2_CHAT_BUCKET)return null;
 return {account,access,secret,bucket,base};
}
const types:Record<string,string>={jpeg:'image/jpeg',png:'image/png',webp:'image/webp',avif:'image/avif',gif:'image/gif'};
export class SocialStorageError extends Error {}
export class SocialImageStorage {
 private client?: S3Client;
 private blockedUntil=0;
 configured(){return !!socialStorageConfig();}
 ready(){return this.configured()&&Date.now()>=this.blockedUntil;}
 private s3(c:Config) {
  return this.client??=new S3Client({region:'auto',endpoint:'https://'+c.account+'.r2.cloudflarestorage.com',credentials:{accessKeyId:c.access,secretAccessKey:c.secret},requestChecksumCalculation:'WHEN_REQUIRED',responseChecksumValidation:'WHEN_REQUIRED',maxAttempts:2});
 }
 private async verify(url:string,type:string) {
  // The database must not point to a private bucket or incorrect public host.
  const r=await fetch(url,{method:'HEAD',redirect:'error',signal:AbortSignal.timeout(8000)});
  if(!r.ok||!r.headers.get('content-type')?.toLowerCase().startsWith(type))throw new Error('R2 public verification failed');
 }
 async archive(id:string,download:()=>Promise<Buffer>):Promise<string> {
  const c=socialStorageConfig();
  if(!c||!this.ready())throw new SocialStorageError('R2 unavailable');
  const Key=keyFor(id),Bucket=c.bucket,url=c.base+'/'+Key;
  const s3=this.s3(c);
  let type:string|undefined;
  try {
   // Recover cleanly if upload succeeded before DB write or server restart.
   const head=await s3.send(new HeadObjectCommand({Bucket,Key}),{abortSignal:AbortSignal.timeout(10000)}).catch(e=>{
    if(e?.$metadata?.httpStatusCode===404||e?.name==='NotFound'||e?.name==='NoSuchKey')return null;
    throw e;
   });
   if(head){
    if(!head.ContentLength||!head.ContentType||!Object.values(types).includes(head.ContentType))throw new Error('Existing object invalid');
    await this.verify(url,head.ContentType);
    return url;
   }
  }catch{this.blockedUntil=Date.now()+300000;throw new SocialStorageError('R2 head/public URL failed');}
  // Download errors are per-photo, not storage failures.
  const data=await download();
  const meta=await sharp(data,{limitInputPixels:25000000}).metadata();
  type=types[meta.format||''];
  if(!type||!meta.width||!meta.height||meta.width*meta.height>25000000||!data.length||data.length>12*1024*1024)throw new Error('Invalid or oversized image');
  try {
   await s3.send(new PutObjectCommand({Bucket,Key,Body:data,ContentLength:data.length,ContentType:type,CacheControl:'public, max-age=31536000, immutable'}),{abortSignal:AbortSignal.timeout(20000)});
   await this.verify(url,type);
   return url;
  }catch{this.blockedUntil=Date.now()+300000;throw new SocialStorageError('R2 upload/public URL failed');}
 }
 destroy(){this.client?.destroy();}
}
