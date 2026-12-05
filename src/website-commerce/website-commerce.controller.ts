import { Body, Controller, Get, Header, HttpCode, Post, Query, Req, UseGuards } from "@nestjs/common";
import { CustomerJwtGuard } from "../storefront/customer-jwt.guard";
import { PayosService } from "./payos.service";
import { WebsiteCommerceService } from "./website-commerce.service";

@Controller("storefront/commerce")
export class WebsiteCommerceController {
  constructor(private readonly service: WebsiteCommerceService, private readonly payos: PayosService) {}

  @Post("payos/webhook")
  @HttpCode(200)
  webhook(@Body() body:any) { return this.payos.webhook(body); }

  @Post("payos/status")
  @HttpCode(200)
  @Header("Cache-Control", "no-store, private")
  paymentStatus(@Body() body:any) { return this.payos.status(body); }

  // Public read-only geography. No customer lookup or shipping operations.
  @Get("addresses/provinces")
  @Header("Cache-Control", "public, max-age=300, s-maxage=3600")
  provinces() { return this.service.addressProvinces(); }

  @Get("addresses/districts")
  @Header("Cache-Control", "public, max-age=300, s-maxage=3600")
  districts(@Query("provinceId") provinceId: string) {
    return this.service.addressDistricts(provinceId);
  }

  @Get("addresses/wards")
  @Header("Cache-Control", "public, max-age=300, s-maxage=3600")
  wards(@Query("provinceId") provinceId: string, @Query("districtId") districtId: string) {
    return this.service.addressWards(provinceId, districtId);
  }

  @Post("quote/us")
  @HttpCode(200)
  @Header("Cache-Control", "no-store, private")
  quoteUs(@Body() body:any) { return this.service.quoteUs(body); }

  @UseGuards(CustomerJwtGuard)
  @Post("orders/account")
  createAccountOrder(@Body() body:any,@Req() req:any) { return this.service.createOrder(body,req.customer.customerId); }

  @Post("orders")
  createOrder(@Body() body: any) {
    return this.service.createOrder(body);
  }
}
