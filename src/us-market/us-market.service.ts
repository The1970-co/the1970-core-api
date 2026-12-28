import { Injectable, BadRequestException, ForbiddenException, ConflictException, ServiceUnavailableException, NotFoundException } from "@nestjs/common";
import { PrismaService } from "../prisma/prisma.service";
import { Prisma } from "@prisma/client";
import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { checkLiveWebhook, missingLiveVariables, configured, paypal, usd, verifyOrder } from "./paypal-live";
import { readUsAddress } from "../website-commerce/us-address";
import { Cron } from "@nestjs/schedule";

type Line={variantId:string;sku:string;name:string;qty:number;cents:number};
const fail=(msg:string):never=>{throw new BadRequestException(msg)};
const hash=(v:string)=>createHash("sha256").update(v).digest("hex");
const isManager=(roles:unknown[])=>roles.some(r=>["owner","admin"].includes(String(r||"").toLowerCase()));
const canManage=(u:any)=>isManager([u?.role,...(Array.isArray(u?.roles)?u.roles:[])]);
const amount=(v:unknown,min=0)=>typeof v==="number"&&Number.isInteger(v)&&v>=min&&v<=10000000?v:fail("Invalid USD cents");
const str=(v:unknown,max=200)=>typeof v==="string"&&v.trim().length<=max?v.trim():fail("Invalid text");
const colorKey=(v:unknown)=>"color:"+String(v||"").trim().normalize("NFC").toLowerCase();
const token=(v:unknown)=>typeof v==="string"&&/^[a-f0-9]{64}$/.test(v)?v:fail("Invalid checkout token");
@Injectable()
export class UsMarketService {
  constructor(private db:PrismaService){}
  private async config(){return this.db.usMarketConfig.findUnique({where:{id:"US"}});}
  async access(u:any){
    if(!process.env.JWT_SECRET||process.env.JWT_SECRET==="dev-secret"||!u?.id)throw new ForbiddenException();
    const manage=canManage(u);
    // owner is a legacy UI capability alias; both global administrator roles have equal access.
    return {canManage:manage,owner:manage,allowed:manage||!!await this.db.usMarketGrant.findUnique({where:{staffId:u.id}})};
  }
  async permit(u:any,manage=false){const a=await this.access(u);if(manage?!a.canManage:!a.allowed)throw new ForbiddenException();}
  storefront(secret:unknown){
    const expected=process.env.PAYPAL_LIVE_STOREFRONT_SECRET||"";
    if(expected.length<32||typeof secret!=="string"||!timingSafeEqual(Buffer.from(hash(secret)),Buffer.from(hash(expected))))throw new ForbiddenException();
  }
  async settings(u:any){
    await this.permit(u,true);
    const [config,branches,staff,grants]=await Promise.all([this.config(),this.db.branch.findMany({where:{isActive:true},select:{id:true,name:true}}), this.db.staffUser.findMany({where:{isActive:true},select:{id:true,name:true,code:true,role:true,roles:{select:{roleCode:true}}},orderBy:{name:"asc"}}),this.db.usMarketGrant.findMany()]);
    return {config:config||{enabled:false,branchId:"",shippingCents:0,policyConfirmed:false},branches,staff:staff.filter(s=>!isManager([s.role,...s.roles.map(r=>r.roleCode)])).map(({id,name,code})=>({id,name,code})),grants,credentialsReady:configured(),missingVariables:missingLiveVariables(),liveEnvironment:process.env.PAYPAL_LIVE_ENABLED==="true"};
  }
  async paypalCheck(u:any){await this.permit(u,true);return checkLiveWebhook();}
  async save(u:any,b:any){
    await this.permit(u,true);
    const branchId=str(b?.branchId,100),shippingCents=amount(b?.shippingCents),enabled=b?.enabled===true,policyConfirmed=b?.policyConfirmed===true;
    if(branchId && (!/^US(?:[-_].+)?$/i.test(branchId)||!await this.db.branch.findFirst({where:{id:branchId,isActive:true}})||["QO","TH","CL","XD"].includes(branchId.toUpperCase())))fail("Choose a separate US stock branch.");
    if(branchId && (await this.db.order.count({where:{branchId}})))fail("Branch has legacy orders; create a separate US branch.");
    const old=await this.config();if(old?.branchId && old.branchId!==branchId && await this.db.usOrder.count({where:{branchId:old.branchId}}))fail("Cannot change US branch after orders exist.");
    if(enabled&&(!branchId||!policyConfirmed||!configured()||process.env.PAYPAL_LIVE_ENABLED!=="true"))fail("Live prerequisites incomplete.");
    return this.db.usMarketConfig.upsert({where:{id:"US"},create:{id:"US",branchId,shippingCents,enabled,policyConfirmed},update:{branchId,shippingCents,enabled,policyConfirmed}});
  }
  async createBranch(u:any){
    await this.permit(u,true);
    const existing=await this.db.branch.findUnique({where:{id:"US"}});
    if(existing)throw new ConflictException("US branch already exists.");
    return this.db.branch.create({data:{id:"US",name:"Kho phân bổ US",isActive:true}});
  }
  async grant(u:any,b:any){
    await this.permit(u,true);
    const staffId=str(b?.staffId,100);
    const staff=await this.db.staffUser.findFirst({where:{id:staffId,isActive:true},select:{role:true,roles:{select:{roleCode:true}}}});
    if(!staff)throw new NotFoundException("Staff not found");
    if(isManager([staff.role,...staff.roles.map(r=>r.roleCode)]))throw new BadRequestException("Owner/Admin already have full US management access.");
    if(b?.allowed===true)await this.db.usMarketGrant.upsert({where:{staffId},create:{staffId,grantedBy:u.id},update:{grantedBy:u.id}});
    else await this.db.usMarketGrant.deleteMany({where:{staffId}});
    return {ok:true};
  }
  async products(u:any,q:string){
    await this.permit(u,true);
    const query=str(q||"",100);
    const rows=await this.db.product.findMany({where:{status:"ACTIVE",websiteListing:{some:{marketInternational:true,status:"PUBLISHED"}},...(query?{OR:[{name:{contains:query,mode:"insensitive"}},{variants:{some:{sku:{contains:query,mode:"insensitive"}}}}]}:{})},select:{id:true,name:true,variants:{where:{status:"ACTIVE"},select:{sku:true}}},take:100,orderBy:{name:"asc"}});
    const price=await this.db.usProductPrice.findMany({where:{productId:{in:rows.map(x=>x.id)}}});
    return rows.map(x=>({...x,cents:price.find(p=>p.productId===x.id)?.cents??null}));
  }
  async price(u:any,b:any){
    await this.permit(u,true);
    const productId=str(b?.productId,100);
    if(!await this.db.product.findUnique({where:{id:productId}}))fail("Unknown product");
    if(b?.cents===null)await this.db.usProductPrice.deleteMany({where:{productId}});
    else {const cents=amount(b?.cents,1);await this.db.usProductPrice.upsert({where:{productId},create:{productId,cents},update:{cents}});}
    return {ok:true};
  }
  private async quoted(tx:Prisma.TransactionClient,b:any){
    const cfg=await tx.usMarketConfig.findUnique({where:{id:"US"}});
    if(!cfg?.enabled||!cfg.branchId||!cfg.policyConfirmed||!configured()||process.env.PAYPAL_LIVE_ENABLED!=="true")throw new ServiceUnavailableException("US checkout is not open yet.");
    if(!await tx.branch.findFirst({where:{id:cfg.branchId,isActive:true}}))throw new ServiceUnavailableException("US stock branch inactive.");
    const requested=b?.items;
    if(!Array.isArray(requested)||!requested.length||requested.length>30)fail("Invalid cart");
    const quantities=new Map<string,number>();
    for(const x of requested){
      const id=str(x?.variantId,100),qty=amount(x?.qty,1);
      const next=(quantities.get(id)||0)+qty;
      if(next>10)fail("Maximum 10 per item");quantities.set(id,next);
    }
    const ids=[...quantities.keys()].sort();
    const variants=await tx.productVariant.findMany({where:{id:{in:ids},status:"ACTIVE",product:{status:"ACTIVE"}},include:{product:{include:{websiteListing:{where:{status:"PUBLISHED",marketInternational:true}}}},inventoryItems:{where:{branchId:cfg.branchId}}}});
    const prices=await tx.usProductPrice.findMany({where:{productId:{in:variants.map(v=>v.productId)}}});
    const lines:Line[]=ids.map(id=>{
      const v=variants.find(x=>x.id===id),qty=quantities.get(id)!;
      if(!v)throw new BadRequestException("Item unavailable");
      const listing=v.product.websiteListing.find(x=>!x.colorKey||x.colorKey===colorKey(v.color));
      const price=prices.find(x=>x.productId===v.productId);
      const inv=v.inventoryItems[0];
      if(!listing||!price||price.cents<=0||!inv||inv.availableQty-inv.reservedQty<qty)fail("An item is unavailable or has no US price.");
      return {variantId:id,sku:v.sku,name:listing!.titleEn||listing!.titleVi,qty,cents:price!.cents};
    });
    const subtotalCents=lines.reduce((a,x)=>a+x.qty*x.cents,0),totalCents=subtotalCents+cfg.shippingCents;
    amount(totalCents,1);
    return {lines,subtotalCents,shippingCents:cfg.shippingCents,totalCents,branchId:cfg.branchId};
  }
  async quote(b:any){const {branchId,...q}=await this.quoted(this.db,b);return q;}
  private address(b:any){
    const a=readUsAddress(b||{});if(!a)fail("Invalid US address");
    const fullName=str(b?.fullName,100),email=str(b?.email,150),phone=str(b?.phone,30),addressLine1=str(b?.addressLine1),addressLine2=str(b?.addressLine2||"");
    if(!fullName||!addressLine1||!/^\S+@\S+\.\S+$/.test(email)||!/^(?:1)?[2-9]\d{9}$/.test(phone.replace(/\D/g,"")))fail("Invalid contact information");
    return {...a!,fullName,email:email.toLowerCase(),phone,addressLine1,addressLine2,country:"US"};
  }
  async start(b:any){
    const t=hash(token(b?.token));
    let order=await this.db.usOrder.findUnique({where:{tokenHash:t}});
    if(!order){
      const address=this.address(b?.address);
      order=await this.db.$transaction(async tx=>{
        await tx.$queryRaw`SELECT 1 FROM pg_advisory_xact_lock(197027)`;
        const active=await tx.usOrder.count({where:{status:{in:["PENDING","CAPTURING"]}}});
        if(active>=50)throw new ConflictException("Checkout temporarily busy.");
        const same=await tx.usOrder.count({where:{status:{in:["PENDING","CAPTURING"]},address:{path:["email"],equals:address.email.toLowerCase()}}});
        if(same>=2)throw new ConflictException("Resume your previous checkout.");
        const q=await this.quoted(tx,b);
        if(b?.totalCents!==q.totalCents)fail("Price changed. Refresh your quote.");
        const id=randomUUID();
        const created=await tx.usOrder.create({data:{id,tokenHash:t,branchId:q.branchId,items:q.lines,address,subtotalCents:q.subtotalCents,shippingCents:q.shippingCents,totalCents:q.totalCents,merchantId:process.env.PAYPAL_LIVE_MERCHANT_ID!}});
        for(const l of q.lines){
          const n=await tx.$executeRaw`UPDATE "InventoryItem" SET "reservedQty"="reservedQty"+${l.qty}, "updatedAt"=now() WHERE "variantId"=${l.variantId} AND "branchId"=${q.branchId} AND "availableQty"-"reservedQty">=${l.qty}`;
          if(n!==1)throw new ConflictException("Stock changed.");
        }
        return created;
      }).catch(async e=>{if(e?.code==="P2002"){const o=await this.db.usOrder.findUnique({where:{tokenHash:t}});if(o)return o;}throw e;});
    }
    if(order.status!=="PENDING"||Date.now()-order.createdAt.getTime()>60*60*1000)throw new ConflictException("Checkout expired or already processed.");
    if(!(await this.config())?.enabled||process.env.PAYPAL_LIVE_ENABLED!=="true")throw new ServiceUnavailableException("US checkout is closed.");
    const a=order.address as any;
    const o=order.paypalOrderId?await paypal("/v2/checkout/orders/"+order.paypalOrderId):await paypal("/v2/checkout/orders","POST",{
      intent:"CAPTURE",purchase_units:[{reference_id:order.id,invoice_id:"US-"+order.id,amount:{currency_code:"USD",value:usd(order.totalCents)},shipping:{name:{full_name:a.fullName},address:{address_line_1:a.addressLine1,...(a.addressLine2?{address_line_2:a.addressLine2}:{}),admin_area_2:a.city,admin_area_1:a.state,postal_code:a.postalCode,country_code:"US"}}}],
      payment_source:{paypal:{experience_context:{shipping_preference:"SET_PROVIDED_ADDRESS",user_action:"PAY_NOW",return_url:"https://the1970.co/cart?paypalLive=return",cancel_url:"https://the1970.co/cart?paypalLive=cancel"}}}
    },"c-"+order.id.replace(/-/g,""));
    if(typeof o.id!=="string"||!/^[A-Z0-9]{8,32}$/.test(o.id))throw new ConflictException("Invalid PayPal ID");
    const saved=await this.db.usOrder.updateMany({where:{id:order.id,status:"PENDING",OR:[{paypalOrderId:null},{paypalOrderId:o.id}]},data:{paypalOrderId:o.id}});
    if(saved.count!==1)throw new ConflictException("Checkout no longer pending.");
    const link=o.links?.find((l:any)=>l.rel==="payer-action"||l.rel==="approve")?.href;
    if(typeof link!=="string"||!/^https:\/\/www\.paypal\.com\//.test(link))throw new ConflictException("PayPal approval unavailable.");
    return {approvalUrl:link};
  }
  private async complete(id:string){
    const o=await this.db.usOrder.findUnique({where:{id}});
    if(!o?.paypalOrderId)throw new NotFoundException();
    if(["PAID","PACKING","SHIPPED","COMPLETED"].includes(o.status))return {status:o.status,orderId:id};
    if(o.status==="CANCELLED")throw new ConflictException("Checkout cancelled.");
    let remote=await paypal("/v2/checkout/orders/"+o.paypalOrderId);
    verifyOrder(remote,o);
    if(remote.status==="APPROVED"){
      const lock=await this.db.usOrder.updateMany({where:{id,status:{in:["PENDING","CAPTURING"]}},data:{status:"CAPTURING"}});
      if(!lock.count)throw new ConflictException("Checkout is not payable.");
      await paypal("/v2/checkout/orders/"+o.paypalOrderId+"/capture","POST",{},"p-"+id.replace(/-/g,""));
      remote=await paypal("/v2/checkout/orders/"+o.paypalOrderId);
    }
    const paid=verifyOrder(remote,o,true);
    if(!paid)return {status:"PENDING",orderId:id};
    await this.db.$transaction(async tx=>{
      const updated=await tx.usOrder.updateMany({where:{id,status:{in:["PENDING","CAPTURING"]}},data:{...paid,status:"PAID",paidAt:new Date()}});
      if(!updated.count)return;
      await tx.usOrder.updateMany({where:{id,review:"PAYMENT.CAPTURE.PENDING"},data:{review:null}});
      for(const l of o.items as unknown as Line[]){
        const n=await tx.$executeRaw`UPDATE "InventoryItem" SET "availableQty"="availableQty"-${l.qty},"reservedQty"="reservedQty"-${l.qty},"updatedAt"=now() WHERE "variantId"=${l.variantId} AND "branchId"=${o.branchId} AND "reservedQty">=${l.qty} AND "availableQty">=${l.qty}`;
        if(n!==1)throw new ConflictException("Stock reconciliation required.");
        await tx.inventoryMovement.create({data:{variantId:l.variantId,branchId:o.branchId,type:"SALE",qty:-l.qty,refType:"US_ORDER",refId:id}});
      }
    });
    const result=await this.db.usOrder.findUniqueOrThrow({where:{id}});
    if(result.status==="CANCELLED"){await this.db.usOrder.update({where:{id},data:{review:"Payment found after cancellation; reconcile manually"}});throw new ConflictException();}
    return {status:result.status,orderId:id};
  }
  async capture(b:any){const o=await this.db.usOrder.findUnique({where:{tokenHash:hash(token(b?.token))}});if(!o)throw new NotFoundException();return this.complete(o.id);}
  private async cancel(id:string){
    await this.db.$transaction(async tx=>{
      const o=await tx.usOrder.findUnique({where:{id}});
      if(!o)return;
      const changed=await tx.usOrder.updateMany({where:{id,status:"PENDING"},data:{status:"CANCELLED"}});
      if(!changed.count)return;
      for(const l of o.items as unknown as Line[]){
        const n=await tx.$executeRaw`UPDATE "InventoryItem" SET "reservedQty"="reservedQty"-${l.qty},"updatedAt"=now() WHERE "variantId"=${l.variantId} AND "branchId"=${o.branchId} AND "reservedQty">=${l.qty}`;
        if(n!==1)throw new ConflictException("Stock reconciliation required.");
      }
    });
  }
  async abandon(b:any){
    const o=await this.db.usOrder.findUnique({where:{tokenHash:hash(token(b?.token))}});
    if(!o)return {status:"CANCELLED"};
    if(o.status==="PENDING")await this.cancel(o.id);
    const latest=await this.db.usOrder.findUniqueOrThrow({where:{id:o.id}});
    if(latest.status!=="CANCELLED")throw new ConflictException("Payment may be processing. Check payment instead.");
    return {status:"CANCELLED"};
  }
  @Cron("*/15 * * * *")
  async expire(){
    const rows=await this.db.usOrder.findMany({where:{status:"PENDING",createdAt:{lt:new Date(Date.now()-3600000)}},select:{id:true},take:100});
    for(const r of rows)await this.cancel(r.id).catch(()=>undefined);
  }
  async webhook(h:any,b:any){
    const v=await paypal("/v1/notifications/verify-webhook-signature","POST",{auth_algo:h["paypal-auth-algo"],cert_url:h["paypal-cert-url"],transmission_id:h["paypal-transmission-id"],transmission_sig:h["paypal-transmission-sig"],transmission_time:h["paypal-transmission-time"],webhook_id:process.env.PAYPAL_LIVE_WEBHOOK_ID,webhook_event:b});
    if(v.verification_status!=="SUCCESS")throw new ForbiddenException();
    const event=String(b?.event_type||""),r=b?.resource;
    if(event.startsWith("CUSTOMER.DISPUTE.")){
      const ids=(Array.isArray(r?.disputed_transactions)?r.disputed_transactions:[]).map((t:any)=>t?.seller_transaction_id).filter((id:any)=>typeof id==="string");
      if(ids.length)await this.db.usOrder.updateMany({where:{captureId:{in:ids}},data:{review:event}});
      return {ok:true};
    }
    const pp=event==="CHECKOUT.ORDER.APPROVED"?r?.id:r?.supplementary_data?.related_ids?.order_id;
    const captureId=event.startsWith("PAYMENT.CAPTURE.")?(r?.supplementary_data?.related_ids?.capture_id || (event==="PAYMENT.CAPTURE.REFUNDED" ? r?.links?.find((l:any)=>l.rel==="up" && /^https:\/\/api-m\.paypal\.com\/v2\/payments\/captures\/[A-Z0-9]+$/.test(l.href))?.href.split("/").pop() : r?.id)):null;
    const o=pp?await this.db.usOrder.findUnique({where:{paypalOrderId:pp}}):captureId?await this.db.usOrder.findUnique({where:{captureId}}):null;
    if(o){
      if(event==="CHECKOUT.ORDER.APPROVED"||event==="PAYMENT.CAPTURE.COMPLETED"){
        if(o.status==="CANCELLED"){if(event==="PAYMENT.CAPTURE.COMPLETED")await this.db.usOrder.update({where:{id:o.id},data:{review:"Capture after cancellation"}});}
        else await this.complete(o.id);
      }else if(["PAYMENT.CAPTURE.REFUNDED","PAYMENT.CAPTURE.REVERSED","PAYMENT.CAPTURE.DENIED","PAYMENT.CAPTURE.PENDING"].includes(event))
        await this.db.usOrder.update({where:{id:o.id},data:{review:event}});
    }
    return {ok:true};
  }
  async orders(u:any){await this.permit(u);const rows=await this.db.usOrder.findMany({orderBy:{createdAt:"desc"},take:200});return rows.map(({tokenHash,...r})=>r);}
  async action(u:any,id:string,b:any){
    await this.permit(u);const o=await this.db.usOrder.findUniqueOrThrow({where:{id}});
    if(b?.action==="reconcile")return this.complete(id);
    if(b?.action==="cancel"&&o.status==="PENDING"){await this.cancel(id);return {ok:true};}
    const next=({PAID:"PACKING",PACKING:"SHIPPED",SHIPPED:"COMPLETED"} as Record<string,string>)[o.status];
    if(!next||o.review||b?.action!==next)throw new ConflictException("Invalid transition or payment requires review.");
    const carrier=next==="SHIPPED"?str(b?.carrier,100):o.carrier,tracking=next==="SHIPPED"?str(b?.tracking,100):o.tracking;
    if(next==="SHIPPED"&&(!carrier||!tracking))fail("Tracking required");
    const n=await this.db.usOrder.updateMany({where:{id,status:o.status,review:null},data:{status:next,carrier,tracking}});
    if(!n.count)throw new ConflictException();return {ok:true};
  }
}
