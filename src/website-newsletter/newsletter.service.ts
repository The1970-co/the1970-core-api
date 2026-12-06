import { BadRequestException, Injectable, NotFoundException } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { Prisma } from '@prisma/client';
import { PrismaService } from '../prisma/prisma.service';

type Subscriber = { id:string; email:string; language:string; status:string; source:string; createdAt:Date; updatedAt:Date; unsubscribedAt:Date|null };
@Injectable()
export class NewsletterService {
  constructor(private readonly prisma:PrismaService) {}
  async subscribe(body:{email?:unknown;language?:unknown;website?:unknown}) {
    if(body?.website) return {success:true}; // Honeypot; no database write.
    const email=typeof body?.email==='string'?body.email.trim().toLowerCase():'';
    if(email.length>254 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) throw new BadRequestException('Email không hợp lệ.');
    const language=body.language==='en'?'en':'vi';
    // Unique index makes concurrent duplicate submissions safe. Never silently reactivate opt-outs.
    await this.prisma.$executeRaw`INSERT INTO "WebsiteNewsletterSubscriber" ("id","email","language")
      VALUES (${randomUUID()},${email},${language}) ON CONFLICT ("email") DO NOTHING`;
    return {success:true};
  }
  private where(q:string,status:string) {
    const search=q.trim().slice(0,254);
    return Prisma.sql`WHERE (${search} = '' OR position(lower(${search}) in lower("email")) > 0)
      AND (${status} = '' OR "status" = ${status})`;
  }
  async list(q='',status='',page=1) {
    if(!['','SUBSCRIBED','UNSUBSCRIBED'].includes(status)) throw new BadRequestException('Trạng thái không hợp lệ.');
    const current=Number.isFinite(page)?Math.max(1,Math.floor(page)):1;
    const where=this.where(q,status);
    const [items,count]=await Promise.all([
      this.prisma.$queryRaw<Subscriber[]>(Prisma.sql`SELECT * FROM "WebsiteNewsletterSubscriber" ${where} ORDER BY "createdAt" DESC,"id" DESC LIMIT 50 OFFSET ${(current-1)*50}`),
      this.prisma.$queryRaw<{count:number}[]>(Prisma.sql`SELECT count(*)::int AS count FROM "WebsiteNewsletterSubscriber" ${where}`),
    ]);
    return {items,total:count[0]?.count??0,page:current,pageSize:50};
  }
  async unsubscribe(id:string) {
    const count=await this.prisma.$executeRaw`UPDATE "WebsiteNewsletterSubscriber" SET "status"='UNSUBSCRIBED',
      "unsubscribedAt"=COALESCE("unsubscribedAt",CURRENT_TIMESTAMP),"updatedAt"=CURRENT_TIMESTAMP WHERE "id"=${id}`;
    if(!count)throw new NotFoundException('Không tìm thấy email.');
    return {success:true};
  }
}
