import { BadRequestException, ForbiddenException, NotFoundException, ServiceUnavailableException } from "@nestjs/common";
import { createHash, createHmac, randomInt, timingSafeEqual, createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { PrismaService } from "../prisma/prisma.service";
const qr: { toDataURL: (value: string, options: any) => Promise<string> } = require("qrcode");
const PREFIX = "POS_PAYOS_";
const ACTIVE = "POS_PAYOS_ACTIVE_";
const digest = (s: string) => createHash("sha256").update(s).digest("hex");
const ordered = (o: Record<string, unknown>) => Object.fromEntries(Object.keys(o).sort().map(k => [k, o[k]]));
const signature = (data: Record<string, unknown>, key: string) => createHmac("sha256", key).update(Object.entries(ordered(data)).map(([k,v]) => {
  if (Array.isArray(v)) v = JSON.stringify(v.map(x => x && typeof x === "object" && !Array.isArray(x) ? ordered(x) : x));
  if (v == null || v === "null" || v === "undefined") v = "";
  return `${k}=${v}`;
}).join("&")).digest("hex");
const validSignature = (a: string, b: string) => /^[a-f0-9]{64}$/i.test(a) && /^[a-f0-9]{64}$/i.test(b) && timingSafeEqual(Buffer.from(a,"hex"),Buffer.from(b,"hex"));
export const posPayosEnabled = () => process.env.PAYOS_ENABLED === "true" && process.env.PAYOS_POS_ENABLED === "true";
// The source is an accounting bucket, not a receiving bank account.
// All active non-cash/non-COD sources can use the configured QR account.
export const posPayosSourceAllowed = (s:any) => s?.isActive === true && !["CASH","COD"].includes(String(s.type||"").trim().toUpperCase());
// A ledger source is not a bank account. Pin the actual payOS receiving account
// independently of POS QR slots (which can be reordered/reconfigured).
export function posPayosBankBin(account:any):string {
  const aliases:Record<string,string>={mb:"970422",mbbank:"970422",vietcombank:"970436",vcb:"970436",acb:"970416",bidv:"970418",techcombank:"970407",tcb:"970407",ocb:"970448",msb:"970426",vpbank:"970432",vpb:"970432",vietinbank:"970415",icb:"970415",agribank:"970405",vba:"970405",tpbank:"970423",tpb:"970423",kienlongbank:"970452",klb:"970452",sacombank:"970403",stb:"970403",hdbank:"970437",hdb:"970437",vib:"970441",shb:"970443",lpbank:"970449",lpb:"970449"};
  for(const raw of [account?.bankCode,account?.bankName]) {
    const code=String(raw||"").trim();
    if(/^\d{6}$/.test(code))return code;
    const bin=aliases[code.toLowerCase().replace(/[^a-z0-9]/g,"")];
    if(bin)return bin;
  }
  return "";
}
export function posPayosBankAccount():{bin:string;number:string}|null {
  const raw=String(process.env.PAYOS_POS_BANK_ACCOUNT||"").trim();
  const m=/^(\d{6}):([0-9]{4,30})$/.exec(raw);
  return m?{bin:m[1],number:m[2]}:null;
}
type Channel = { id:string; bin:string; number:string; client:string; api:string; secret:string };
const CHANNEL_PREFIX = "POS_PAYOS_CHANNEL_";
const LEGACY_CHANNEL = "legacy";
function legacyCredentials() {
  const client=process.env.PAYOS_CLIENT_ID?.trim(),api=process.env.PAYOS_API_KEY?.trim(),secret=process.env.PAYOS_CHECKSUM_KEY?.trim();
  if(!client||!api||!secret)throw new ServiceUnavailableException("Thiếu cấu hình kênh payOS mặc định.");
  return {client,api,secret};
}
function configKey(){
  const raw=String(process.env.PAYOS_POS_CONFIG_KEY||"").trim();
  if(!/^[a-f0-9]{64}$/i.test(raw))throw new ServiceUnavailableException("Thiếu khóa mã hóa PAYOS_POS_CONFIG_KEY trên Backend.");
  return Buffer.from(raw,"hex");
}
function channelId(bin:string,number:string){return digest(`${bin}:${number}`);}
function seal(c:Channel){
  const iv=randomBytes(12),cipher=createCipheriv("aes-256-gcm",configKey(),iv);
  cipher.setAAD(Buffer.from(CHANNEL_PREFIX+c.id));
  const encrypted=Buffer.concat([cipher.update(JSON.stringify(c),"utf8"),cipher.final()]);
  return {iv:iv.toString("hex"),tag:cipher.getAuthTag().toString("hex"),ciphertext:encrypted.toString("hex")};
}
function openChannel(id:string,value:any):Channel{
  try{
    const decipher=createDecipheriv("aes-256-gcm",configKey(),Buffer.from(value.iv,"hex"));
    decipher.setAAD(Buffer.from(CHANNEL_PREFIX+id));decipher.setAuthTag(Buffer.from(value.tag,"hex"));
    const c=JSON.parse(Buffer.concat([decipher.update(Buffer.from(value.ciphertext,"hex")),decipher.final()]).toString("utf8")) as Channel;
    if(c.id!==id||channelId(c.bin,c.number)!==id||!c.client||!c.api||!c.secret)throw new Error("invalid channel");
    return c;
  }catch{throw new ServiceUnavailableException("Không đọc được cấu hình kênh POS payOS. Kiểm tra khóa mã hóa; không chuyển sang QR thủ công.");}
}
export function posPayosAccountAllowed(account:any,channels:ReadonlyArray<Pick<Channel,"bin"|"number">>):boolean {
  return !!account&&account.isActive===true&&channels.some(c=>c.bin===posPayosBankBin(account)&&c.number===String(account.accountNumber||"").replace(/\s/g,""));
}
export type PosPayosReceipt = {
  orderCode?: string; createdAt: string; branchName: string; customerPhone: string; note: string;
  subtotal: number; discount: number;
  items: Array<{sku:string; productName:string; color:string; size:string; qty:number; price:number}>;
  payments: Array<{sourceName:string; amount:number}>;
};
export type PosPayosRecord = {
  code:number; staffId:string; branchId:string; amount:number; total:number; sourceId:string; sourceName:string;
  paymentIndex:number; channelId?:string; bankBin:string; accountNumber:string; accountName:string; payload:any;
  receipt?:PosPayosReceipt; expiresAt:number; linkId?:string; qrUrl?:string; checkoutUrl?:string; description?:string; bankVerified?:boolean;
  qrAccountNumber?:string; qrAccountName?:string; virtualAccount?:boolean;
  amountPaid:number; providerStatus?:string; verifiedAt?:string; review?:string; references?:string[];
  lastCreate?:number; lastCheck?:number; orderId?:string; orderCode?:string; financeSynced?:boolean;
};
export class PosPayosService {
  constructor(private readonly prisma:PrismaService) {}
  staff(user:any) { const id=String(user?.id||"").trim(); if(!id) throw new ForbiddenException("Thiếu định danh nhân viên.");return id; }
  private key(staffId:string){return ACTIVE+digest(staffId);}
  async lockActive(tx:any,staffId:string){
    const key=this.key(staffId);
    await tx.$executeRaw`INSERT INTO "SystemSetting" ("key","value","createdAt","updatedAt") VALUES (${key}, '{}'::jsonb, NOW(), NOW()) ON CONFLICT ("key") DO NOTHING`;
    await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${key} FOR UPDATE`;
    const row=await tx.systemSetting.findUnique({where:{key}});
    return Number(row?.value?.code||0);
  }
  async get(code:number,db:any=this.prisma):Promise<PosPayosRecord|null>{
    if(!Number.isSafeInteger(code)||code<1000000000000||code>=9000000000000) return null;
    const row=await db.systemSetting.findUnique({where:{key:PREFIX+code}});
    return row?.value as PosPayosRecord || null;
  }
  async own(code:number,staffId:string,db:any=this.prisma){const r=await this.get(code,db);if(!r||r.staffId!==staffId)throw new NotFoundException("Không tìm thấy phiên thanh toán POS.");return r;}
  async active(staffId:string){const row=await this.prisma.systemSetting.findUnique({where:{key:this.key(staffId)}});return this.get(Number((row?.value as any)?.code||0));}
  // Only the backend ever decrypts API credentials. Channel IDs are stable for the actual bank account, not mutable QR slot IDs.
  async channels(db:any=this.prisma):Promise<Channel[]> {
    const rows=await db.systemSetting.findMany({where:{key:{startsWith:CHANNEL_PREFIX}},select:{key:true,value:true}});
    const result:Channel[]=rows.filter((row:any)=>row.value?.pending!==true).map((row:any)=>openChannel(String(row.key).slice(CHANNEL_PREFIX.length),row.value));
    const legacy=posPayosBankAccount();
    if(legacy)result.unshift({id:LEGACY_CHANNEL,...legacy,...legacyCredentials()});
    if(new Set(result.map(c=>`${c.bin}:${c.number}`)).size!==result.length)throw new ServiceUnavailableException("Trùng tài khoản payOS giữa Railway và cấu hình POS. Giữ PAYOS_POS_BANK_ACCOUNT là tài khoản gốc của bộ PAYOS_CLIENT_ID hiện tại; các tài khoản mới chỉ thêm trong POS.");
    return result;
  }
  async listChannels(){
    const channels=await this.channels();
    return {configured:channels.map(c=>({bin:c.bin,accountNumber:c.number,legacy:c.id===LEGACY_CHANNEL})),canAdd:/^[a-f0-9]{64}$/i.test(String(process.env.PAYOS_POS_CONFIG_KEY||"").trim())};
  }
  async addChannel(account:any,input:any){
    configKey();
    const bin=posPayosBankBin(account),number=String(account?.accountNumber||"").replace(/\s/g,"");
    if(!account?.isActive||!/^\d{6}$/.test(bin)||!/^\d{4,30}$/.test(number))throw new BadRequestException("Tài khoản QR không hợp lệ.");
    const field=(v:unknown)=>typeof v==="string"?v.trim():"";
    const client=field(input?.clientId),api=field(input?.apiKey),secret=field(input?.checksumKey);
    if([client,api,secret].some(v=>!v||v.length>512||/\s/.test(v)))throw new BadRequestException("Nhập đủ Client ID, API Key và Checksum Key hợp lệ.");
    const existing=await this.channels();
    if(existing.some(c=>c.bin===bin&&c.number===number))throw new BadRequestException("Tài khoản này đã có kênh payOS. Không tạo trùng.");
    if(existing.some(c=>c.client===client)||process.env.PAYOS_CLIENT_ID?.trim()===client)throw new BadRequestException("Client ID đã được dùng cho kênh khác. Mỗi tài khoản cần kênh riêng.");
    const id=channelId(bin,number),key=CHANNEL_PREFIX+id,value=seal({id,bin,number,client,api,secret});
    const webhookUrl=new URL(process.env.PAYOS_POS_WEBHOOK_URL||"https://the1970-core-api-production.up.railway.app/storefront/commerce/payos/webhook");
    if(webhookUrl.protocol!=="https:"||webhookUrl.username||webhookUrl.password||webhookUrl.pathname!=="/storefront/commerce/payos/webhook"||webhookUrl.search||webhookUrl.hash)throw new ServiceUnavailableException("URL webhook POS không hợp lệ.");
    // Stage credentials so the signed registration sample can be validated. No payment can use this channel yet.
    // Clean up a staged record abandoned by a crashed deployment; the live call has a 15s timeout.
    await this.prisma.systemSetting.deleteMany({where:{key,updatedAt:{lt:new Date(Date.now()-120000)},value:{path:["pending"],equals:true}}});
    try{await this.prisma.systemSetting.create({data:{key,value:{...value,pending:true}}});}catch{throw new BadRequestException("Đang có cấu hình tài khoản này. Kiểm tra danh sách hoặc thử lại sau.");}
    try{
      // Dedicated channel only: confirm-webhook registers/updates the provider webhook.
      // Unlike payment-request responses, the documented confirm-webhook response is not signed;
      // the actual registration sample is signed and verified by the existing webhook endpoint.
      const response=await fetch("https://api-merchant.payos.vn/confirm-webhook",{method:"POST",headers:{"x-client-id":client,"x-api-key":api,"Content-Type":"application/json",Accept:"application/json"},body:JSON.stringify({webhookUrl:webhookUrl.toString()}),cache:"no-store",redirect:"error",signal:AbortSignal.timeout(15000)});
      const data=await response.json().catch(()=>null);
      if(!response.ok||data?.code!=="00"||!data?.data)throw new ServiceUnavailableException("payOS chưa xác nhận webhook. Kiểm tra 3 khóa, trạng thái kênh và kết nối Backend.");
      if(String(data.data.accountNumber||"").replace(/\s/g,"")!==number)throw new BadRequestException("Số tài khoản payOS không khớp tài khoản QR đã chọn. Kiểm tra lại kênh.");
      // Do not activate if another request removed/replaced this staged configuration.
      const updated=await this.prisma.systemSetting.updateMany({where:{key,value:{equals:{...value,pending:true}}},data:{value}});
      if(updated.count!==1)throw new ServiceUnavailableException("Cấu hình đã thay đổi, kiểm tra lại danh sách kênh.");
    }catch(error){
      await this.prisma.systemSetting.deleteMany({where:{key,value:{equals:{...value,pending:true}}}}).catch(()=>{});
      if(error instanceof BadRequestException||error instanceof ServiceUnavailableException)throw error;
      throw new ServiceUnavailableException("Chưa xác nhận được kênh payOS. Kiểm tra kết nối và thử lại; không có yêu cầu thanh toán nào được tạo.");
    }
    return this.listChannels();
  }
  private async credentials(r:PosPayosRecord){
    // Old records have no channelId; they always belong to the original environment channel.
    if(!r.channelId||r.channelId===LEGACY_CHANNEL)return legacyCredentials();
    const row=await this.prisma.systemSetting.findUnique({where:{key:CHANNEL_PREFIX+r.channelId}});
    if(!row||(row.value as any)?.pending===true)throw new ServiceUnavailableException("Kênh payOS của phiên này không còn cấu hình. Không tạo lại QR.");
    const c=openChannel(r.channelId,row.value);
    if(c.bin!==r.bankBin||c.number!==r.accountNumber)throw new ServiceUnavailableException("Kênh payOS của phiên không khớp tài khoản.");
    return c;
  }
  async verifyRecordWebhook(r:PosPayosRecord,data:Record<string,unknown>,sig:string){
    return validSignature(sig,signature(data,(await this.credentials(r)).secret));
  }
  async verifyUnknownWebhook(data:Record<string,unknown>,sig:string){
    // Registration sample: accept a valid configured signature, never update an unknown order.
    const rows=await this.prisma.systemSetting.findMany({where:{key:{startsWith:CHANNEL_PREFIX}},select:{key:true,value:true}});
    return rows.some(row=>validSignature(sig,signature(data,openChannel(row.key.slice(CHANNEL_PREFIX.length),row.value).secret)));
  }
  private origin(){const u=new URL(process.env.PAYOS_STOREFRONT_URL||"https://web.the1970.co");if(u.protocol!=="https:"||u.username||u.password)throw new ServiceUnavailableException("URL payOS không hợp lệ.");return u.origin;}
  private async request(r:PosPayosRecord,path:string,body?:Record<string,unknown>){const {client,api,secret}=await this.credentials(r);const res=await fetch("https://api-merchant.payos.vn"+path,{method:body?"POST":"GET",headers:{"x-client-id":client,"x-api-key":api,"Content-Type":"application/json",Accept:"application/json"},...(body?{body:JSON.stringify(body)}:{}),cache:"no-store",redirect:"error",signal:AbortSignal.timeout(10000)});const j=await res.json().catch(()=>null);if(!res.ok||j?.code!=="00"||!j?.data||!validSignature(String(j.signature||""),signature(j.data,secret)))throw new ServiceUnavailableException("Chưa xác minh được phản hồi payOS.");return j.data;}
  private link(value:any){const s=String(value||"");if(!/^[a-zA-Z0-9-]{10,100}$/.test(s))throw new ServiceUnavailableException("Mã link payOS không hợp lệ.");return s;}
  private async patch(code:number,fn:(r:PosPayosRecord)=>PosPayosRecord){return this.prisma.$transaction(async tx=>{await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${PREFIX+code} FOR UPDATE`;const live=await this.get(code,tx);if(!live)throw new NotFoundException();const next=fn(live);await tx.systemSetting.update({where:{key:PREFIX+code},data:{value:next as any}});return next;});}
  async prepare(input:Omit<PosPayosRecord,"code"|"expiresAt"|"amountPaid">){
    if(!posPayosEnabled())throw new BadRequestException("POS payOS chưa bật.");this.origin();
    const target=(await this.channels()).find(c=>c.bin===input.bankBin&&c.number===input.accountNumber);
    if(!target||target.bin!==input.bankBin||target.number!==input.accountNumber)throw new BadRequestException("Tài khoản QR này chưa liên kết kênh payOS POS. Kiểm tra cấu hình tài khoản nhận tiền.");
    const code=randomInt(1000000000000,9000000000000);
    console.info("[POS_PAYOS_CHANNEL]", JSON.stringify({code,branchId:input.branchId,bankBin:input.bankBin,accountLast4:input.accountNumber.slice(-4),channelType:target.id===LEGACY_CHANNEL?"railway":"database",channelId:target.id===LEGACY_CHANNEL?"legacy":target.id.slice(0,12)}));
    const r:PosPayosRecord={...input,channelId:target.id,code,...(input.receipt?{receipt:{...input.receipt,orderCode:`ORD-POS-${code}`}}:{}),expiresAt:Math.floor(Date.now()/1000)+30*60,amountPaid:0};
    const record=await this.prisma.$transaction(async tx=>{const existing=await this.lockActive(tx,r.staffId);if(existing){const previous=await this.get(existing,tx);if(previous)throw new BadRequestException("Đang có phiên payOS chưa kết thúc. Mở lại phiên hiện tại.");}await tx.systemSetting.create({data:{key:PREFIX+code,value:r as any}});await tx.systemSetting.update({where:{key:this.key(r.staffId)},data:{value:{code}}});return r;});
    await this.createLink(record.code);return this.view((await this.get(code))!);
  }
  async createLink(code:number){
    if(!posPayosEnabled())return;
    let claim=false;
    const r=await this.patch(code,l=>{if(l.linkId||l.review||l.orderId||l.expiresAt<=Date.now()/1000||Date.now()-(l.lastCreate||0)<15000)return l;claim=true;return {...l,lastCreate:Date.now()};});
    if(!claim)return;
    try{
      const root=this.origin();const fields={amount:r.amount,cancelUrl:root,description:`P${String(code).slice(-8)}`,orderCode:code,returnUrl:root};
      const data=await this.request(r,"/v2/payment-requests",{...fields,expiredAt:r.expiresAt,signature:signature(fields,(await this.credentials(r)).secret)});
      if(Number(data.orderCode)!==code||Number(data.amount)!==r.amount||data.currency!=="VND")throw new ServiceUnavailableException("Yêu cầu payOS không khớp.");
      const linkId=this.link(data.paymentLinkId),url=new URL(String(data.checkoutUrl||""));if(url.origin!=="https://pay.payos.vn"||url.username||url.password)throw new ServiceUnavailableException("URL payOS không hợp lệ.");
      // request() has verified the HMAC of the full response using the pinned channel.
      // addChannel() only activates a DB channel after confirm-webhook returns the exact
      // configured settlement account. This also holds for DB channels enrolled by the previous version.
      // BIDV and MB VietQR Pro may return a per-payment virtual account instead of the
      // settlement account. Only allow this for an enrolled, pinned DB channel after HMAC verification.
      // Legacy Railway channels and other banks still require an exact account-number match.
      const qrAccountNumber=String(data.accountNumber||"").trim();
      const qrAccountName=String(data.accountName||"").trim();
      const bankMatches=String(data.bin)===r.bankBin;
      const exact=qrAccountNumber.replace(/\s/g,"")===r.accountNumber;
      const virtualAccountBank=r.bankBin==="970418"||r.bankBin==="970422";
      const virtualAccount=bankMatches&&!exact&&virtualAccountBank&&
        !!r.channelId&&r.channelId!==LEGACY_CHANNEL&&r.channelId===channelId(r.bankBin,r.accountNumber)&&
        /^[A-Za-z0-9-]{4,64}$/.test(qrAccountNumber);
      const bankVerified=bankMatches&&(exact||virtualAccount)&&!!qrAccountName&&qrAccountName.length<=256;
      console.info("[POS_PAYOS_BANK_CHECK]", JSON.stringify({code,branchId:r.branchId,channelType:!r.channelId||r.channelId===LEGACY_CHANNEL?"railway":"database",expectedBin:r.bankBin,returnedBin:String(data.bin||"").replace(/[^0-9]/g,"").slice(0,12),expectedAccountLast4:r.accountNumber.slice(-4),returnedAccountLast4:qrAccountNumber.slice(-4).replace(/[^A-Za-z0-9]/g,"*"),expectedAccountLength:r.accountNumber.length,returnedAccountLength:qrAccountNumber.length,bankMatches,exact,virtualAccount,accountNamePresent:!!qrAccountName,accountNameLength:qrAccountName.length,bankVerified}));
      await this.patch(code,l=>{if(l.linkId&&l.linkId!==linkId)throw new ServiceUnavailableException("Mã link không khớp.");return {...l,linkId,bankVerified,description:String(data.description||fields.description),checkoutUrl:url.toString(),...(bankVerified?{qrAccountNumber,qrAccountName,virtualAccount}:{review:"Tài khoản nhận tiền payOS không khớp tài khoản QR POS. Không chuyển tiền."})};});
      if(bankVerified&&typeof data.qrCode==="string"&&data.qrCode.length>0&&data.qrCode.length<=4096){const qrUrl=await qr.toDataURL(data.qrCode,{width:360,margin:3,errorCorrectionLevel:"M"});await this.patch(code,l=>({...l,qrUrl}));}
    }catch{try{await this.sync(code);}catch{/* Keep the same code for retry. Never generate another QR. */}}
  }
  private async apply(code:number,data:any,expectedLink?:string){
    const linkId=this.link(data.id),paid=data.amountPaid,remaining=data.amountRemaining,status=String(data.status||"");
    if(Number(data.orderCode)!==code||!Number.isSafeInteger(paid)||paid<0||!Number.isSafeInteger(remaining)||remaining<0||!status)throw new ServiceUnavailableException("Số tiền payOS không hợp lệ.");
    return this.patch(code,l=>{
      if(Number(data.amount)!==l.amount||(l.linkId&&l.linkId!==linkId)||(expectedLink&&expectedLink!==linkId))throw new ServiceUnavailableException("Thông tin payOS không khớp.");
      if(paid<l.amountPaid||l.verifiedAt&&status!=="PAID"||["CANCELLED","EXPIRED"].includes(l.providerStatus||"")&&paid===l.amountPaid&&status==="PENDING")return l;
      const references=Array.isArray(data.transactions)?data.transactions.map((t:any)=>String(t?.reference||"").slice(0,120)).filter(Boolean).slice(0,100):[];
      const next:PosPayosRecord={...l,linkId,amountPaid:paid,providerStatus:status,references:references.length?references:(l.references||[])};
      if(paid>l.amount||paid>0&&l.bankVerified===false||paid>0&&["CANCELLED","EXPIRED"].includes(status)||status==="PAID"&&(paid!==l.amount||remaining!==0))next.review="Giao dịch cần đối soát; không hoàn tất POS tự động.";
      else if(status==="PAID"&&paid===l.amount&&remaining===0&&l.bankVerified&&!l.review)next.verifiedAt=l.verifiedAt||new Date().toISOString();
      return next;
    });
  }
  async sync(code:number,expectedLink?:string){const r=await this.get(code);if(!r)return null;const data=await this.request(r,`/v2/payment-requests/${encodeURIComponent(r.linkId||String(code))}`);return this.apply(code,data,expectedLink);}
  // Called only after the existing website webhook verifies the provider signature.
  async signedWebhook(data:any){const code=Number(data.orderCode);if(!await this.get(code))return false;const r=await this.sync(code,this.link(data.paymentLinkId));if(!r||r.amountPaid<Number(data.amount)||r.amountPaid===r.amount&&r.providerStatus!=="PAID")throw new ServiceUnavailableException("Giao dịch POS đang đồng bộ.");return true;}
  async status(code:number,staffId:string,retry=false){let r=await this.own(code,staffId);if(!r.orderId&&!r.verifiedAt){let claim=false;await this.patch(code,l=>{if(Date.now()-(l.lastCheck||0)<5000)return l;claim=true;return {...l,lastCheck:Date.now()};});if(claim){try{await this.sync(code);}catch{/* no inference */}}if(retry)await this.createLink(code);r=await this.own(code,staffId);}return this.view(r);}
  async cancel(code:number,staffId:string){const r=await this.own(code,staffId);if(r.orderId||r.verifiedAt||r.amountPaid>0)throw new BadRequestException("Đã nhận tiền; không được hủy yêu cầu. Cần đối soát.");if(!r.linkId)throw new BadRequestException("Chưa xác minh được link. Thử lại kiểm tra trước khi hủy.");const live=await this.sync(code);if(!live||live.amountPaid>0||live.verifiedAt)throw new BadRequestException("Đã nhận tiền; không được hủy.");if(!["CANCELLED","EXPIRED"].includes(live.providerStatus||"")){const data=await this.request(r,`/v2/payment-requests/${encodeURIComponent(r.linkId)}/cancel`,{cancellationReason:"POS cancelled by staff"});await this.apply(code,data);}return this.view((await this.get(code))!);}
  async acknowledge(code:number,staffId:string){await this.prisma.$transaction(async tx=>{const active=await this.lockActive(tx,staffId);if(active!==code)return;await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${PREFIX+code} FOR UPDATE`;const r=await this.own(code,staffId,tx);if(!(r.orderId&&r.financeSynced)&&!(r.amountPaid===0&&["CANCELLED","EXPIRED"].includes(r.providerStatus||"")))throw new BadRequestException("Phiên thanh toán chưa kết thúc.");await tx.systemSetting.update({where:{key:this.key(staffId)},data:{value:{}}});});return {ok:true};}
  async lockForFinalization(tx:any,code:number,staffId:string){const active=await this.lockActive(tx,staffId);await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${PREFIX+code} FOR UPDATE`;const r=await this.own(code,staffId,tx);if(r.orderId)return r;if(active!==code||r.review||!r.bankVerified||!r.verifiedAt||r.amountPaid!==r.amount||r.providerStatus!=="PAID")throw new BadRequestException("payOS chưa xác nhận đủ tiền.");return r;}
  async consume(tx:any,r:PosPayosRecord,order:any){await tx.systemSetting.update({where:{key:PREFIX+r.code},data:{value:{...r,orderId:String(order.id),orderCode:String(order.orderCode)} as any}});}
  async markFinanceSynced(tx:any,r:PosPayosRecord){await tx.systemSetting.update({where:{key:PREFIX+r.code},data:{value:{...r,financeSynced:true} as any}});}
  view(r:PosPayosRecord){const state=r.orderId?(r.financeSynced?"COMPLETED":"SAVED_PENDING_FINANCE"):r.amountPaid===0&&["CANCELLED","EXPIRED"].includes(r.providerStatus||"")?"CLOSED":r.review||r.amountPaid>0&&!r.bankVerified?"REVIEW":r.verifiedAt?"PAID":r.amountPaid>0?"PARTIAL":r.expiresAt<=Date.now()/1000?"EXPIRED_PENDING":r.linkId&&r.bankVerified?"PENDING":"LINK_UNAVAILABLE";const show=r.bankVerified&&r.expiresAt>Date.now()/1000&&state==="PENDING";return {receipt:r.receipt||null,code:r.code,branchId:r.branchId,amount:r.amount,total:r.total,amountPaid:r.amountPaid,state,sourceName:r.sourceName,customerName:String(r.payload?.customerName||""),itemCount:Array.isArray(r.payload?.items)?r.payload.items.reduce((n:number,i:any)=>n+Number(i.qty),0):0,otherPayments:(r.payload?.payments||[]).filter((_:any,i:number)=>i!==r.paymentIndex).map((p:any)=>({amount:p.amount,sourceId:p.paymentSourceId})),qrUrl:show?r.qrUrl||null:null,checkoutUrl:show?r.checkoutUrl||null:null,description:r.description||null,accountNumber:r.bankVerified?(r.qrAccountNumber||r.accountNumber):r.accountNumber,accountName:r.bankVerified?(r.qrAccountName||r.accountName):r.accountName,virtualAccount:r.virtualAccount===true,review:r.review||(r.amountPaid>0&&!r.bankVerified?"Có tiền về nhưng chưa xác minh tài khoản nhận. Cần quản lý đối soát.":null),orderId:r.orderId||null,orderCode:r.orderCode||null};}
}
