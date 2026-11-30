import { BadRequestException, Injectable, Logger, NotFoundException, ServiceUnavailableException } from "@nestjs/common";
import { createHash, createHmac, randomBytes, randomInt, timingSafeEqual } from "node:crypto";
import { PrismaService } from "../prisma/prisma.service";
import { PosPayosService } from "../order/pos-payos.service";

// The existing backend already uses qrcode. No public QR image provider receives the payment payload.
const qr: { toDataURL: (value: string, options: {width:number;margin:number;errorCorrectionLevel:string}) => Promise<string> } = require("qrcode");
const PREFIX = "WEBSITE_PAYOS_";
type Transfer = { bankName:string; accountNumber:string; accountName:string; amount:number; transferNote:string; qrUrl:string; checkoutUrl:string };
type RecordData = { orderId:string; code:number; amount:number; tokenHash:string; sourceId:string; expiresAt:number; linkExpiresAt:number; linkId?:string; transfer?:Transfer; providerStatus?:string; amountPaid?:number; review?:string; references?:string[]; verifiedAt?:string; lastCheck?:number; lastCreate?:number };
const hash = (s:string) => createHash("sha256").update(s).digest("hex");
const equal = (a:string,b:string) => /^[a-f0-9]{64}$/i.test(a) && /^[a-f0-9]{64}$/i.test(b) && timingSafeEqual(Buffer.from(a,"hex"),Buffer.from(b,"hex"));
const sort = (obj:Record<string,unknown>) => Object.fromEntries(Object.keys(obj).sort().map(k=>[k,obj[k]]));
// Match the official NodeJS payment-requests signature example, not payout signatures.
export function paymentSignature(data:Record<string,unknown>, secret:string) {
  const text = Object.entries(sort(data)).map(([k,v])=> {
    if (Array.isArray(v)) v=JSON.stringify(v.map(x=>x && typeof x==="object" && !Array.isArray(x) ? sort(x) : x));
    if (v==null || v==="null" || v==="undefined") v="";
    return `${k}=${v}`;
  }).join("&");
  return createHmac("sha256",secret).update(text).digest("hex");
}

@Injectable()
export class PayosService {
  private readonly logger = new Logger(PayosService.name);
  constructor(private readonly prisma:PrismaService) {}
  get enabled(){ return process.env.PAYOS_ENABLED === "true"; }
  private credentials(){
    const client=process.env.PAYOS_CLIENT_ID?.trim(), api=process.env.PAYOS_API_KEY?.trim(), secret=process.env.PAYOS_CHECKSUM_KEY?.trim();
    if(!client||!api||!secret) throw new ServiceUnavailableException("Kênh thanh toán chưa được cấu hình.");
    return {client,api,secret};
  }
  private origin(){
    const url=new URL(process.env.PAYOS_STOREFRONT_URL || "https://web.the1970.co");
    if(url.protocol!=="https:" || url.username || url.password) throw new ServiceUnavailableException("PAYOS_STOREFRONT_URL không hợp lệ.");
    return url.origin;
  }
  assertReady(){ this.credentials(); this.origin(); }
  prepare(){
    this.assertReady();
    const code=randomInt(100000000000,999999999999);
    const token=randomBytes(32).toString("hex");
    // A checkout link expires after 30 minutes; the receipt token lasts 30 days.
    const now=Math.floor(Date.now()/1000);
    return {code,token,tokenHash:hash(token),expiresAt:now+30*86400,linkExpiresAt:now+30*60};
  }
  async persist(tx:any, prepared:ReturnType<PayosService["prepare"]>, orderId:string, amount:number, sourceId:string){
    const value:RecordData={orderId,code:prepared.code,amount,sourceId,tokenHash:prepared.tokenHash,expiresAt:prepared.expiresAt,linkExpiresAt:prepared.linkExpiresAt};
    await tx.systemSetting.create({data:{key:PREFIX+prepared.code,value}});
  }
  private async record(code:number, db:any=this.prisma):Promise<RecordData|null>{
    const row=await db.systemSetting.findUnique({where:{key:PREFIX+code}});
    return row ? row.value as RecordData : null;
  }
  private async request(path:string,body?:Record<string,unknown>){
    const {client,api,secret}=this.credentials();
    const res=await fetch("https://api-merchant.payos.vn"+path,{method:body?"POST":"GET",headers:{"x-client-id":client,"x-api-key":api,"Content-Type":"application/json",Accept:"application/json"},...(body?{body:JSON.stringify(body)}:{}),cache:"no-store",redirect:"error",signal:AbortSignal.timeout(10000)});
    const json=await res.json().catch(()=>null);
    if(!res.ok||json?.code!=="00"||!json?.data||!equal(String(json.signature||""),paymentSignature(json.data,secret))) throw new ServiceUnavailableException("Chưa xác minh được dữ liệu từ payOS.");
    return json.data;
  }
  private async patch(code:number, fn:(r:RecordData)=>RecordData){
    return this.prisma.$transaction(async tx=>{
      await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${PREFIX+code} FOR UPDATE`;
      const live=await this.record(code,tx);if(!live) throw new NotFoundException("Không tìm thấy thanh toán.");
      const next=fn(live);
      await tx.systemSetting.update({where:{key:PREFIX+code},data:{value:next as any}});
      return next;
    });
  }
  private linkId(value:unknown){const id=String(value||"");if(!/^[a-zA-Z0-9-]{10,100}$/.test(id))throw new ServiceUnavailableException("Mã link payOS không hợp lệ.");return id;}
  private checkoutUrl(value:unknown){const url=new URL(String(value||""));if(url.origin!=="https://pay.payos.vn"||url.username||url.password)throw new ServiceUnavailableException("Đường dẫn thanh toán không hợp lệ.");return url.toString();}
  async createLink(code:number){
    const rec=await this.record(code);if(!rec) throw new NotFoundException();
    if(rec.linkId||rec.review||rec.linkExpiresAt<=Date.now()/1000) return;
    // Atomic throttle across instances. Retry uses the same orderCode, never creates a new order.
    let claimed=false;
    await this.patch(code,r=>{if(r.linkId||r.review||Date.now()-(r.lastCreate||0)<20000)return r;claimed=true;return {...r,lastCreate:Date.now()};});
    if(!claimed)return;
    try {
      const order=await this.prisma.order.findUnique({where:{id:rec.orderId},include:{payments:true}});
      if(!order||order.status==="CANCELLED"||order.paymentStatus!=="UNPAID"||Number(order.finalAmount)!==rec.amount||!order.payments.some(p=>p.transactionRef?.endsWith(`:PAYOS:${code}`)))return;
      const {secret}=this.credentials(), root=this.origin();
      const fields={amount:rec.amount,cancelUrl:root+"/cart",description:`WEB${code}`,orderCode:code,returnUrl:root+"/cart"};
      const data=await this.request("/v2/payment-requests",{...fields,expiredAt:rec.linkExpiresAt,signature:paymentSignature(fields,secret)});
      if(Number(data.orderCode)!==code||Number(data.amount)!==rec.amount||data.currency!=="VND"||!data.qrCode||typeof data.qrCode!=="string"||data.qrCode.length>4096)throw new ServiceUnavailableException("Dữ liệu QR không khớp đơn.");
      const linkId=this.linkId(data.paymentLinkId), checkoutUrl=this.checkoutUrl(data.checkoutUrl);
      // Persist the link before QR rendering, so a rendering failure cannot lose the payment mapping.
      await this.patch(code,r=>{if(r.linkId&&r.linkId!==linkId)throw new ServiceUnavailableException("Mã thanh toán không khớp.");return {...r,linkId,providerStatus:r.providerStatus||String(data.status||"PENDING")};});
      const qrUrl=await qr.toDataURL(data.qrCode,{width:360,margin:3,errorCorrectionLevel:"M"});
      const transfer:Transfer={bankName:String(data.bin||""),accountNumber:String(data.accountNumber||""),accountName:String(data.accountName||""),amount:rec.amount,transferNote:String(data.description||fields.description),qrUrl,checkoutUrl};
      await this.patch(code,r=>({...r,transfer}));
    }catch{
      // A network timeout may mean payOS already created the link. Recover via GET by the same code.
      try{await this.sync(code);}catch{this.logger.warn(`payOS link chưa xác minh: ${code}`);}
    }
  }
  private async sync(code:number, expectedLink?:string){
    const rec=await this.record(code);if(!rec)return;
    const data=await this.request(`/v2/payment-requests/${encodeURIComponent(rec.linkId||String(code))}`);
    const linkId=this.linkId(data.id);
    if(Number(data.orderCode)!==code||Number(data.amount)!==rec.amount||(rec.linkId&&rec.linkId!==linkId)||(expectedLink&&expectedLink!==linkId))throw new ServiceUnavailableException("Thông tin payOS không khớp.");
    const paid=Number(data.amountPaid), remaining=Number(data.amountRemaining), providerStatus=String(data.status||"");
    if(typeof data.amountPaid!=="number"||typeof data.amountRemaining!=="number"||!Number.isSafeInteger(paid)||paid<0||!Number.isSafeInteger(remaining)||remaining<0||!providerStatus)throw new ServiceUnavailableException("Số tiền payOS không hợp lệ.");
    // Serialize with the existing internal payment confirmation (same order row lock).
    await this.prisma.$transaction(async tx=>{
      await tx.$queryRaw`SELECT "id" FROM "Order" WHERE "id" = ${rec.orderId} FOR UPDATE`;
      await tx.$queryRaw`SELECT "key" FROM "SystemSetting" WHERE "key" = ${PREFIX+code} FOR UPDATE`;
      const live=await this.record(code,tx);if(!live)return;
      if(live.linkId&&live.linkId!==linkId)throw new ServiceUnavailableException("Mã link không khớp.");
      const order=await tx.order.findUnique({where:{id:live.orderId},include:{payments:true,shipment:true}});
      // Ignore an older provider response after a newer successful reconciliation.
      if(paid<Number(live.amountPaid||0))return;
      const references=Array.isArray(data.transactions)?data.transactions.map((t:any)=>String(t?.reference||"").slice(0,120)).filter(Boolean).slice(0,100):[];
      const next:RecordData={...live,linkId,amountPaid:paid,providerStatus,references:references.length?references:(live.references||[])};
      const intent=order?.payments.find(p=>p.transactionRef?.endsWith(`:PAYOS:${code}`));
      if(paid>0){
        if(!order||!intent||order.status==="CANCELLED"||Number(order.finalAmount)!==live.amount||order.currency!=="VND"||order.salesChannel!=="VN_WEB"||order.branchId!=="QO"||intent.paymentSourceId!==live.sourceId||order.payments.length!==1||Number(order.shipment?.codAmount||0)>0||paid>live.amount){
          next.review="Đã nhận tiền nhưng đơn/số tiền cần đối soát.";
        } else if(providerStatus==="PAID"&&paid===live.amount&&remaining===0){
          if(intent.status==="UNPAID"&&Number(intent.amount)===0&&order.paymentStatus==="UNPAID"){
            await tx.payment.update({where:{id:intent.id},data:{amount:live.amount,status:"PAID",paidAt:new Date(),note:[intent.note,`payOS xác nhận đủ tiền · ${code} · ${linkId}${references.length?` · Ref ${references.join(", ")}`:""}`].filter(Boolean).join(" | ")}});
            await tx.order.update({where:{id:order.id},data:{paymentStatus:"PAID"}});
            next.verifiedAt=new Date().toISOString();delete next.review;
          } else if(intent.status==="PAID"&&Number(intent.amount)===live.amount&&order.paymentStatus==="PAID"){
            if(live.verifiedAt) delete next.review;
            else next.review="Đã xác nhận nội bộ trước webhook; đối soát payOS để tránh ghi trùng.";
          } else next.review="Trạng thái thanh toán nội bộ không khớp.";
        } else if(providerStatus==="PAID"||providerStatus==="CANCELLED"||providerStatus==="EXPIRED")next.review="Số tiền đã nhận cần đối soát.";
      }
      if(next.review&&next.review!==live.review&&order){
        await tx.order.update({where:{id:order.id},data:{note:[order.note,`PAYOS CẦN ĐỐI SOÁT ${code}: ${next.review} Đã nhận ${paid} VND.`].filter(Boolean).join(" | ")}});
      }
      await tx.systemSetting.update({where:{key:PREFIX+code},data:{value:next as any}});
    });
    return {paid,providerStatus,expected:rec.amount};
  }
  async webhook(body:any){
    const data=body?.data,sig=String(body?.signature||"");
    if(!data||typeof data!=="object"||Array.isArray(data)||!/^[a-f0-9]{64}$/i.test(sig))throw new BadRequestException("Chữ ký payOS không hợp lệ.");
    const code=Number(data.orderCode),web=Number.isSafeInteger(code)&&await this.record(code);
    const posService=new PosPayosService(this.prisma);
    const pos=!web&&Number.isSafeInteger(code)?await posService.get(code):null;
    // Known orders only accept their own channel signature. Unknown codes are registration samples or unrelated transfers.
    let valid=false;
    if(pos){valid=await posService.verifyRecordWebhook(pos,data,sig);}
    else {
      try{valid=equal(sig,paymentSignature(data,this.credentials().secret));}catch(error){if(web)throw error;}
      if(!web&&!valid)valid=await posService.verifyUnknownWebhook(data,sig);
    }
    if(!valid)throw new BadRequestException("Chữ ký payOS không hợp lệ.");
    if(!Number.isSafeInteger(code)||body.success!==true||body.code!=="00"||data.code!=="00"||data.currency!=="VND"||!Number.isSafeInteger(Number(data.amount))||Number(data.amount)<=0)return {success:true};
    if(!web){if(pos)await posService.signedWebhook(data);return {success:true};}
    // Do not count webhook amounts directly. Fetch verified cumulative paid amount, including split/replayed events.
    const result=await this.sync(code,this.linkId(data.paymentLinkId));
    // If the authoritative read lags behind the signed event, request a provider retry.
    if(!result||result.paid<Number(data.amount)||(result.paid===result.expected&&result.providerStatus!=="PAID"))throw new ServiceUnavailableException("Giao dịch đang đồng bộ; vui lòng gửi lại webhook.");
    return {success:true};
  }
  async status(body:any){
    const code=Number(body?.code), token=String(body?.token||"");
    if(!Number.isSafeInteger(code)||!(/^[a-f0-9]{64}$/.test(token)))throw new NotFoundException("Không tìm thấy thanh toán.");
    let rec=await this.record(code);
    if(!rec||!equal(hash(token),rec.tokenHash)||rec.expiresAt<Date.now()/1000)throw new NotFoundException("Không tìm thấy thanh toán.");
    if(!rec.verifiedAt){
      let claimed=false;
      await this.patch(code,r=>{if(Date.now()-(r.lastCheck||0)<30000)return r;claimed=true;return {...r,lastCheck:Date.now()};});
      if(claimed){try{await this.sync(code);}catch{ /* Keep waiting; never infer success from a network error. */ }}
      rec=(await this.record(code))!;
      if(body?.retry===true&&this.enabled&&!rec.linkId&&!rec.review){await this.createLink(code);rec=(await this.record(code))!;}
    }
    const order=await this.prisma.order.findUnique({where:{id:rec.orderId},select:{status:true,paymentStatus:true}});
    if(!order||order.status==="CANCELLED"||["REFUNDED","FAILED"].includes(String(order.paymentStatus))) {
      return {...this.publicStatus(rec),state:Number(rec.amountPaid||0)>0?"REVIEW":"CLOSED",transfer:null,checkoutUrl:null};
    }
    return this.publicStatus(rec);
  }
  async initial(code:number){await this.createLink(code);const r=await this.record(code);if(!r)throw new NotFoundException();return this.publicStatus(r);}
  private publicStatus(r:RecordData){
    const state=r.review?"REVIEW":r.verifiedAt?"PAID":r.providerStatus==="CANCELLED"||r.providerStatus==="EXPIRED"||r.linkExpiresAt<=Date.now()/1000?"CLOSED":Number(r.amountPaid||0)>0?"PARTIAL":r.linkId?"PENDING":"LINK_UNAVAILABLE";
    return {state,amount:r.amount,amountPaid:r.amountPaid||0,transfer:r.transfer||null,checkoutUrl:r.linkId?(r.transfer?.checkoutUrl||`https://pay.payos.vn/web/${r.linkId}`):null};
  }
}
