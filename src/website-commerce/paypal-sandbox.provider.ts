import { BadGatewayException } from "@nestjs/common";

export type Intent = {
  reference: string; cents: number; fingerprint: string; expiresAt: number;
  merchant: string; origin: string; providerId?: string; approvalUrl?: string; captureId?: string;
};
const API = "https://api-m.sandbox.paypal.com";
export const paypalId = (id: unknown): id is string => typeof id === "string" && /^[A-Z0-9]{8,32}$/.test(id);
export function approvalUrl(value: unknown): string {
  if (typeof value !== "string") throw new BadGatewayException("Invalid sandbox approval URL.");
  const url = new URL(value);
  if (url.origin !== "https://www.sandbox.paypal.com" || url.username || url.password || url.pathname !== "/checkoutnow") throw new BadGatewayException("Invalid sandbox approval URL.");
  return url.href;
}
const sameAmount = (amount: any, cents: number) =>
  amount?.currency_code === "USD" && typeof amount.value === "string" &&
  /^\d+\.\d{2}$/.test(amount.value) && Math.round(Number(amount.value) * 100) === cents;

export function verifyOrder(order: any, intent: Intent, providerId: string) {
  const unit = order?.purchase_units?.[0];
  if (!paypalId(providerId) || order?.id !== providerId || order.intent !== "CAPTURE" ||
      order.purchase_units?.length !== 1 || unit?.reference_id !== intent.reference ||
      unit?.payee?.merchant_id !== intent.merchant || !sameAmount(unit?.amount, intent.cents)) {
    throw new BadGatewayException("Sandbox order verification failed.");
  }
  const captures = unit.payments?.captures;
  if (order.status === "COMPLETED") {
    const capture = captures?.[0];
    if (captures?.length !== 1 || capture?.status !== "COMPLETED" || capture.final_capture !== true ||
        !paypalId(capture.id) || !sameAmount(capture.amount, intent.cents)) {
      // A pending or refunded capture must never be reported as completed.
      return { status: "PENDING" as const };
    }
    return { status: "COMPLETED" as const, captureId: capture.id as string };
  }
  if (captures?.length) return { status: "PENDING" as const };
  return { status: order.status === "APPROVED" ? "APPROVED" as const : "PENDING" as const };
}

export class SandboxProvider {
  constructor(private readonly client: string, private readonly secret: string) {}
  private async request(path: string, init: RequestInit) {
    let response: Response;
    try {
      response = await fetch(API + path, { ...init, redirect: "error", cache: "no-store", signal: AbortSignal.timeout(10000) });
      if (!response.ok) throw new Error("upstream");
      return await response.json();
    } catch { throw new BadGatewayException("PayPal sandbox unavailable; retry the same session."); }
  }
  async token(): Promise<string> {
    const result = await this.request("/v1/oauth2/token", {
      method: "POST", headers: { Authorization: "Basic " + Buffer.from(this.client + ":" + this.secret).toString("base64"), "Content-Type": "application/x-www-form-urlencoded" }, body: "grant_type=client_credentials"
    });
    if (typeof result?.access_token !== "string" || !result.access_token) throw new BadGatewayException("Sandbox authentication failed.");
    return result.access_token;
  }
  private headers(token: string, requestId?: string) {
    return { Authorization: "Bearer " + token, "Content-Type": "application/json", Prefer: "return=representation", ...(requestId ? {"PayPal-Request-Id": requestId} : {}) };
  }
  async create(token: string, intent: Intent) {
    const order = await this.request("/v2/checkout/orders", {method:"POST",headers:this.headers(token,"c-"+intent.reference),body:JSON.stringify({
      intent:"CAPTURE", purchase_units:[{reference_id:intent.reference,amount:{currency_code:"USD",value:(intent.cents/100).toFixed(2)},payee:{merchant_id:intent.merchant}}],
      payment_source:{paypal:{experience_context:{user_action:"PAY_NOW",shipping_preference:"NO_SHIPPING",return_url:intent.origin+"/cart?paypalSandbox=return",cancel_url:intent.origin+"/cart?paypalSandbox=cancel"}}}
    })});
    if (!paypalId(order?.id)) throw new BadGatewayException("Invalid sandbox order ID.");
    // GET returns authoritative details even if the create response is minimal.
    verifyOrder(await this.get(token,order.id),intent,order.id);
    const link = order.links?.find((x:any)=>x.rel==="payer-action" || x.rel==="approve");
    return {providerId:order.id as string,approvalUrl:approvalUrl(link?.href)};
  }
  get(token:string,id:string) {
    if (!paypalId(id)) throw new BadGatewayException("Invalid sandbox order ID.");
    return this.request("/v2/checkout/orders/"+id,{method:"GET",headers:this.headers(token)});
  }
  async capture(token:string,intent:Intent,id:string) {
    if (!paypalId(id)) throw new BadGatewayException("Invalid sandbox order ID.");
    const before = verifyOrder(await this.get(token,id),intent,id);
    if (before.status !== "APPROVED") return before;
    await this.request("/v2/checkout/orders/"+id+"/capture",{method:"POST",headers:this.headers(token,"p-"+intent.reference),body:"{}"});
    return verifyOrder(await this.get(token,id),intent,id);
  }
}
