import { Injectable, ServiceUnavailableException } from '@nestjs/common';
import { S3Client, PutObjectCommand, GetObjectCommand, HeadObjectCommand, DeleteObjectCommand, CopyObjectCommand } from '@aws-sdk/client-s3';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';

@Injectable()
export class MusicStorage {
  private client?: S3Client;
  private bucket() {
    if (!process.env.R2_MUSIC_BUCKET) throw new ServiceUnavailableException('Chưa cấu hình R2_MUSIC_BUCKET.');
    return process.env.R2_MUSIC_BUCKET;
  }
  configured() {
    return ['R2_ACCOUNT_ID','R2_ACCESS_KEY_ID','R2_SECRET_ACCESS_KEY','R2_MUSIC_BUCKET'].every(k=>!!process.env[k]);
  }
  private s3() {
    if (!this.configured()) throw new ServiceUnavailableException('Chưa cấu hình Cloudflare R2 cho âm nhạc.');
    return this.client ??= new S3Client({
      region:'auto', endpoint: 'https://'+process.env.R2_ACCOUNT_ID+'.r2.cloudflarestorage.com',
      credentials:{accessKeyId:process.env.R2_ACCESS_KEY_ID!,secretAccessKey:process.env.R2_SECRET_ACCESS_KEY!},
      requestChecksumCalculation:'WHEN_REQUIRED', responseChecksumValidation:'WHEN_REQUIRED',
    });
  }
  upload(key:string, type:string, size:number) {
    return getSignedUrl(this.s3(),new PutObjectCommand({Bucket:this.bucket(),Key:key,ContentType:type,ContentLength:size}),{expiresIn:size>80*1024*1024?7200:900,signableHeaders:new Set(["content-type","content-length"])});
  }
  play(key:string,duration=0) {
    const expiresIn=Math.min(26*3600,Math.max(7200,Math.ceil(Number.isFinite(duration)?duration:0)+7200));
    return getSignedUrl(this.s3(),new GetObjectCommand({Bucket:this.bucket(),Key:key}),{expiresIn});
  }
  head(key:string) {return this.s3().send(new HeadObjectCommand({Bucket:this.bucket(),Key:key}));}
  promote(from:string,to:string,etag?:string) {
    const bucket=this.bucket();
    return this.s3().send(new CopyObjectCommand({Bucket:bucket,Key:to,CopySource:bucket+'/'+from.split('/').map(encodeURIComponent).join('/'),...(etag?{CopySourceIfMatch:etag}:{})}));
  }
  remove(key:string) {return this.s3().send(new DeleteObjectCommand({Bucket:this.bucket(),Key:key}));}
}
