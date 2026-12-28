import { Body, Controller, Header, HttpCode, Post } from "@nestjs/common";
import { PayPalSandboxService } from "./paypal-sandbox.service";

@Controller("storefront/commerce/paypal-sandbox")
export class PayPalSandboxController {
  constructor(private readonly service:PayPalSandboxService) {}
  @Post("start")
  @HttpCode(200)
  @Header("Cache-Control","no-store, private")
  start(@Body() body:any) { return this.service.start(body); }
  @Post("capture")
  @HttpCode(200)
  @Header("Cache-Control","no-store, private")
  capture(@Body() body:any) { return this.service.capture(body); }
}
