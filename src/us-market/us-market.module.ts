import { Body, Controller, Get, Headers, Module, Param, Post, Query, Req, UseGuards } from "@nestjs/common";
import { JwtGuard } from "../auth/jwt.guard";
import { UsMarketService } from "./us-market.service";
@Controller("us/admin")
@UseGuards(JwtGuard)
class UsAdminController {
  constructor(private s:UsMarketService){}
  @Get("access") access(@Req() r:any){return this.s.access(r.user);}
  @Get("settings") settings(@Req() r:any){return this.s.settings(r.user);}
  @Post("settings") save(@Req() r:any,@Body() b:any){return this.s.save(r.user,b);}
  @Post("branch") branch(@Req() r:any){return this.s.createBranch(r.user);}
  @Post("grant") grant(@Req() r:any,@Body() b:any){return this.s.grant(r.user,b);}
  @Get("products") products(@Req() r:any,@Query("q") q:string){return this.s.products(r.user,q);}
  @Post("price") price(@Req() r:any,@Body() b:any){return this.s.price(r.user,b);}
  @Get("orders") orders(@Req() r:any){return this.s.orders(r.user);}
  @Post("orders/:id") action(@Req() r:any,@Param("id") id:string,@Body() b:any){return this.s.action(r.user,id,b);}
}
@Controller("us/checkout")
class UsCheckoutController {
  constructor(private s:UsMarketService){}
  @Post("quote") quote(@Headers("x-us-storefront-secret") k:string,@Body() b:any){this.s.storefront(k);return this.s.quote(b);}
  @Post("start") start(@Headers("x-us-storefront-secret") k:string,@Body() b:any){this.s.storefront(k);return this.s.start(b);}
  @Post("capture") capture(@Headers("x-us-storefront-secret") k:string,@Body() b:any){this.s.storefront(k);return this.s.capture(b);}
  @Post("abandon") abandon(@Headers("x-us-storefront-secret") k:string,@Body() b:any){this.s.storefront(k);return this.s.abandon(b);}
  @Post("webhook") webhook(@Headers() h:any,@Body() b:any){return this.s.webhook(h,b);}
}
@Module({controllers:[UsAdminController,UsCheckoutController],providers:[UsMarketService,JwtGuard]})
export class UsMarketModule {}
