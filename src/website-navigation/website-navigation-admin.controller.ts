import {
  Body,
  Controller,
  Get,
  Patch,
  Param,
  Post,
  Query,
  UseGuards,
} from "@nestjs/common";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import { RequirePermissions } from "../auth/decorators/require-permissions.decorator";
import { WebsiteNavigationService } from "./website-navigation.service";

@UseGuards(JwtGuard, PermissionGuard)
@Controller("website/navigation")
export class WebsiteNavigationAdminController {
  constructor(private readonly service: WebsiteNavigationService) {}

  @Patch("scope/:scope")
  @RequirePermissions("website.edit")
  saveScope(@Param("scope") scope:string,@Query("market") market:string|undefined,@Body() body:any){return this.service.saveScope(market,scope,body?.config);}
  @Post("scope/:scope/publish")
  @RequirePermissions("website.publish", "website.edit")
  publishScope(@Param("scope") scope:string,@Query("market") market:string|undefined,@Body() body:any){return this.service.saveScope(market,scope,body?.config,true);}
  @Get()
  @RequirePermissions("website.view")
  get(@Query("market") market?: string) {
    return this.service.getAdmin(market);
  }

  @Patch()
  @RequirePermissions("website.edit")
  save(
    @Query("market") market: string | undefined,
    @Body() body: any,
  ) {
    return this.service.saveDraft(
      market,
      body?.config ?? body,
    );
  }

  @Post("publish")
  @RequirePermissions("website.publish")
  publish(@Query("market") market?: string) {
    return this.service.publish(market);
  }
}
