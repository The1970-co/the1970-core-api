import { Body, Controller, Get, Header, Post, Query } from "@nestjs/common";
import { WebsiteCommerceService } from "./website-commerce.service";

@Controller("storefront/commerce")
export class WebsiteCommerceController {
  constructor(private readonly service: WebsiteCommerceService) {}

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

  @Post("orders")
  createOrder(@Body() body: any) {
    return this.service.createOrder(body);
  }
}
