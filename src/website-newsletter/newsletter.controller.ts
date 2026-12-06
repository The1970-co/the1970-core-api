import { Body, Controller, Get, Header, HttpCode, HttpException, Param, Patch, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtGuard } from '../auth/jwt.guard';
import { PermissionGuard } from '../auth/guards/permission.guard';
import { RequirePermissions } from '../auth/decorators/require-permissions.decorator';
import { NewsletterService } from './newsletter.service';

@Controller('storefront/newsletter')
export class NewsletterPublicController {
  private readonly attempts=new Map<string,{count:number;until:number}>();
  constructor(private readonly service:NewsletterService) {}
  @Post()
  @HttpCode(200)
  @Header('Cache-Control','no-store')
  subscribe(@Body() body:{email?:unknown;language?:unknown;website?:unknown},@Req() req:{ip?:string}) {
    const now=Date.now();
    for(const [key,value] of this.attempts)if(value.until<=now)this.attempts.delete(key);
    const key=req.ip||'unknown';
    const entry=this.attempts.get(key)||{count:0,until:now+60000};
    if(entry.count>=30 || this.attempts.size>=10000)throw new HttpException('Vui lòng thử lại sau.',429);
    entry.count++;this.attempts.set(key,entry);
    return this.service.subscribe(body);
  }
}
@UseGuards(JwtGuard,PermissionGuard)
@Controller('website/newsletter')
export class NewsletterAdminController {
  constructor(private readonly service:NewsletterService) {}
  @Get()
  @Header('Cache-Control','no-store, private')
  @RequirePermissions('website.view')
  list(@Query('q') q='',@Query('status') status='',@Query('page') page='1') {return this.service.list(q,status,Number(page));}
  @Patch(':id/unsubscribe')
  @RequirePermissions('website.edit')
  unsubscribe(@Param('id') id:string) {return this.service.unsubscribe(id);}
}
