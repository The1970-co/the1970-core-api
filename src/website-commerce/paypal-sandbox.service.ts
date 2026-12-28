import { BadRequestException, ForbiddenException, Injectable, NotFoundException, ConflictException } from "@nestjs/common";
import { createHash, timingSafeEqual } from "node:crypto";
import { PrismaService } from "../prisma/prisma.service";
import { Intent, SandboxProvider } from "./paypal-sandbox.provider";

const sha = (v:string) => createHash("sha256").update(v).digest("hex");
const prefix = "WEBSITE_PAYPAL_SANDBOX_";
type Item = {variantId:string;qty:number};
function cart(body:any): Item[] {
  if (!Array.isArray(body?.items) || body.items.length < 1 || body.items.length > 100) throw new BadRequestException("Invalid test cart.");
  const seen = new Set<string>();
  return body.items.map((x:any) => {
    if (typeof x?.variantId !== "string" || !/^[a-zA-Z0-9_-]{1,100}$/.test(x.variantId) || !Number.isInteger(x.qty) || x.qty<1 || x.qty>99 || seen.has(x.variantId)) throw new BadRequestException("Invalid test cart item.");
    seen.add(x.variantId); return {variantId:x.variantId,qty:x.qty};
  }).sort((a:Item,b:Item)=>a.variantId.localeCompare(b.variantId));
}
function config() {
  const e = process.env;
  if (e.PAYPAL_SANDBOX_ENABLED !== "true") throw new NotFoundException();
  const client=e.PAYPAL_SANDBOX_CLIENT_ID, secret=e.PAYPAL_SANDBOX_CLIENT_SECRET, merchant=e.PAYPAL_SANDBOX_MERCHANT_ID, key=e.PAYPAL_SANDBOX_TEST_KEY;
  let origin:URL;
  try { origin=new URL(e.PAYPAL_SANDBOX_STOREFRONT_URL || ""); } catch { throw new NotFoundException(); }
  // Explicitly disallow the known production hosts; stage must have its own HTTPS hostname.
  if (!client || !secret || !merchant || !/^[A-Z0-9]{8,32}$/.test(merchant) || !key || key.length<32 || origin.protocol!=="https:" || origin.username || origin.password || origin.pathname!=="/" || origin.search || origin.hash || ["the1970.co","www.the1970.co","web.the1970.co","operations.the1970.co","the1970.vn","www.the1970.vn"].includes(origin.hostname)) throw new NotFoundException();
  return {client,secret,merchant,key,origin:origin.origin};
}
function tokenKey(token:unknown) {
  if(typeof token!=="string" || !/^[a-f0-9]{64}$/.test(token))throw new BadRequestException("Invalid test session.");
  return prefix+sha(token);
}
function authenticate(value:unknown,key:string) {
  if(typeof value!=="string" || value.length>256 || !timingSafeEqual(Buffer.from(sha(value)),Buffer.from(sha(key))))throw new ForbiddenException("Test access required.");
}
@Injectable()
export class PayPalSandboxService {
  constructor(private readonly prisma:PrismaService) {}
  private async read(key:string):Promise<Intent|null> {
    const row=await this.prisma.systemSetting.findUnique({where:{key}});
    return row ? row.value as unknown as Intent : null;
  }
  private valid(intent:Intent,cfg:ReturnType<typeof config>) {
    if(intent.expiresAt<=Date.now() || intent.merchant!==cfg.merchant || intent.origin!==cfg.origin)throw new ConflictException("Sandbox session expired or configuration changed. Do not retry it.");
  }
  async start(body:any,quote:(body:{items:Item[]})=>Promise<{currency:string;subtotal:number}>) {
    const cfg=config(); authenticate(body?.testKey,cfg.key);
    const key=tokenKey(body?.requestToken), items=cart(body), fingerprint=sha(JSON.stringify(items));
    const expected=body?.expectedSubtotal;
    if(typeof expected!=="number"||!Number.isFinite(expected)||expected<=0||Math.abs(expected*100-Math.round(expected*100))>0.000001)throw new BadRequestException("Invalid expected USD price.");
    let intent=await this.read(key);
    if(!intent) {
      const priced=await quote({items});
      const cents=Math.round(priced.subtotal*100);
      if(priced.currency!=="USD" || !Number.isSafeInteger(cents) || cents<=0 || cents!==Math.round(expected*100))throw new ConflictException("USD price changed. Refresh the cart.");
      const initial:Intent={reference:key.slice(prefix.length,prefix.length+30),cents,fingerprint,expiresAt:Date.now()+2*60*60*1000,merchant:cfg.merchant,origin:cfg.origin};
      const row=await this.prisma.systemSetting.upsert({where:{key},create:{key,value:initial,note:"PayPal sandbox only; not a sales order"},update:{}});
      intent=row.value as unknown as Intent;
    }
    this.valid(intent,cfg);
    if(intent.fingerprint!==fingerprint||intent.cents!==Math.round(expected*100))throw new ConflictException("Cart changed; use a new test session.");
    if(intent.captureId)return this.capture({requestToken:body.requestToken});
    if(intent.providerId&&intent.approvalUrl)return {status:"APPROVAL_REQUIRED",approvalUrl:intent.approvalUrl};
    const provider=new SandboxProvider(cfg.client,cfg.secret);
    const result=await provider.create(await provider.token(),intent);
    // Concurrent starts have the same provider idempotency key; never overwrite a capture.
    await this.prisma.$transaction(async tx=>{
      await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${key} FOR UPDATE`;
      const row=await tx.systemSetting.findUniqueOrThrow({where:{key}});
      const current=row.value as unknown as Intent;
      if(current.providerId && current.providerId!==result.providerId)throw new ConflictException("Provider order conflict.");
      await tx.systemSetting.update({where:{key},data:{value:{...current,...result}}});
    });
    return {status:"APPROVAL_REQUIRED",approvalUrl:result.approvalUrl};
  }
  async capture(body:any) {
    const cfg=config(),key=tokenKey(body?.requestToken),intent=await this.read(key);
    if(!intent)throw new NotFoundException();
    this.valid(intent,cfg);
    if(!intent.providerId)throw new ConflictException("No sandbox order yet. Retry start.");
    const provider=new SandboxProvider(cfg.client,cfg.secret);
    const result=await provider.capture(await provider.token(),intent,intent.providerId);
    if(result.status==="COMPLETED")await this.prisma.$transaction(async tx=>{
      await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${key} FOR UPDATE`;
      const row=await tx.systemSetting.findUniqueOrThrow({where:{key}});
      const current=row.value as unknown as Intent;
      if(current.providerId!==intent.providerId || (current.captureId && current.captureId!==result.captureId))throw new ConflictException("Capture conflict.");
      await tx.systemSetting.update({where:{key},data:{value:{...current,captureId:result.captureId}}});
    });
    return result.status==="COMPLETED"?result:{status:"PENDING"};
  }
}
