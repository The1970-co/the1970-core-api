import { Controller, Get, Query, Param } from "@nestjs/common";
import { WebsiteHomepageService } from "./website-homepage.service";

@Controller("storefront/homepage")
export class WebsiteHomepagePublicController {
  constructor(private readonly service: WebsiteHomepageService) {}

  @Get("landing/:slug")
  landing(@Param("slug") slug:string){return this.service.publicLanding(slug);}
  @Get()
  get(@Query("market") market?: string) {
    return this.service.publicConfig(market);
  }
}
