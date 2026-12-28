import { BadGatewayException, ServiceUnavailableException } from "@nestjs/common";

const base = "https://api-m.paypal.com";
export const usd = (cents: number) => (cents / 100).toFixed(2);
export function cents(value: unknown): number {
  if (typeof value !== "string" || !/^\d{1,8}\.\d{2}$/.test(value)) return -1;
  return Number(value.replace(".", ""));
}
export function configured() {
  return ["PAYPAL_LIVE_CLIENT_ID","PAYPAL_LIVE_CLIENT_SECRET","PAYPAL_LIVE_MERCHANT_ID","PAYPAL_LIVE_WEBHOOK_ID","PAYPAL_LIVE_STOREFRONT_SECRET"].every(k => !!process.env[k]?.trim()) &&
    (process.env.PAYPAL_LIVE_STOREFRONT_SECRET?.length ?? 0) >= 32;
}
async function request(path: string, init: RequestInit) {
  try {
    const r = await fetch(base + path, { ...init, redirect:"error", signal:AbortSignal.timeout(15000) });
    const data = await r.json();
    if (!r.ok) throw new Error("PayPal request rejected");
    return data;
  } catch { throw new BadGatewayException("PayPal has not confirmed the operation. Retry the same checkout."); }
}
export async function paypal(path: string, method="GET", body?: unknown, id?: string) {
  const client=process.env.PAYPAL_LIVE_CLIENT_ID, secret=process.env.PAYPAL_LIVE_CLIENT_SECRET;
  if (!client || !secret) throw new ServiceUnavailableException("PayPal not configured");
  const auth=await request("/v1/oauth2/token",{method:"POST",headers:{Authorization:"Basic "+Buffer.from(client+":"+secret).toString("base64"),"Content-Type":"application/x-www-form-urlencoded"},body:"grant_type=client_credentials"});
  if(!auth.access_token) throw new BadGatewayException("PayPal authentication failed");
  return request(path,{method,headers:{Authorization:"Bearer "+auth.access_token,"Content-Type":"application/json",Prefer:"return=representation",...(id?{"PayPal-Request-Id":id}:{})},...(body!==undefined?{body:JSON.stringify(body)}:{})});
}
export function verifyOrder(remote:any, order:{id:string; totalCents:number; merchantId:string; address:unknown}, completed=false) {
  const units=remote?.purchase_units, unit=units?.[0], a=(order.address as any);
  const shipping=unit?.shipping?.address;
  if(remote?.intent!=="CAPTURE" || units?.length!==1 || unit?.reference_id!==order.id || unit?.payee?.merchant_id!==order.merchantId ||
    unit?.amount?.currency_code!=="USD" || cents(unit.amount.value)!==order.totalCents ||
    shipping?.country_code!=="US" || shipping?.postal_code!==a.postalCode ||
    shipping?.admin_area_1!==a.state || shipping?.admin_area_2?.trim().toLowerCase()!==a.city.toLowerCase() ||
    shipping?.address_line_1?.trim().toLowerCase()!==a.addressLine1.toLowerCase() ||
    (shipping?.address_line_2||"").trim().toLowerCase()!==(a.addressLine2||"").toLowerCase())
    throw new BadGatewayException("PayPal order details do not match. Contact support.");
  if (!completed) return null;
  const captures=unit?.payments?.captures, cap=captures?.[0];
  if(remote.status!=="COMPLETED" || captures?.length!==1 || cap?.status!=="COMPLETED" || !cap.id ||
    cap.amount?.currency_code!=="USD" || cents(cap.amount.value)!==order.totalCents) return null;
  const breakdown=cap.seller_receivable_breakdown;
  const fee=breakdown?.paypal_fee?.currency_code==="USD"?cents(breakdown.paypal_fee.value):-1;
  const net=breakdown?.net_amount?.currency_code==="USD"?cents(breakdown.net_amount.value):-1;
  return { captureId:String(cap.id), feeCents:fee>=0?fee:null, netCents:net>=0?net:null };
}
