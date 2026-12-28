import { Body, Controller, Header, HttpCode, Post } from "@nestjs/common";
import { PayPalSandboxService } from "./paypal-sandbox.service";
import { WebsiteCommerceService } from "./website-commerce.service";

@Controller("storefront/commerce/paypal-sandbox")
export class PayPalSandboxController {
  constructor(private readonly service:PayPalSandboxService,private readonly commerce:WebsiteCommerceService) {}
  @Post("start")
  @HttpCode(200)
  @Header("Cache-Control","no-store, private")
  start(@Body() body:any) { return this.service.start(body, input=>this.commerce.quoteUs(input)); }
  @Post("capture")
  @HttpCode(200)
  @Header("Cache-Control","no-store, private")
  capture(@Body() body:any) { return this.service.capture(body); }
}
