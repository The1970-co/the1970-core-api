import { Body, Controller, Get, Put, Post, Param, Req, UseGuards } from '@nestjs/common';
import { JwtGuard } from '../auth/jwt.guard';
import { WorkScheduleService } from './work-schedule.service';
@Controller('work-schedule')
@UseGuards(JwtGuard)
export class WorkScheduleController {
 constructor(private service:WorkScheduleService){}
 @Get('global-access') access(@Req() r:any){return this.service.access(r.user);}
 @Put('global-access') toggle(@Req() r:any,@Body() b:any){return this.service.toggle(r.user,b?.enabled);}
 @Put('branch-defaults') defaults(@Req() r:any,@Body() b:any){return this.service.setDefaults(r.user,b);}
 @Get('people') people(@Req() r:any){return this.service.people(r.user);}
 @Post('people') create(@Req() r:any,@Body() b:any){return this.service.person(r.user,b);}
 @Put('people/:id') update(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.person(r.user,b,id);}
 @Get('pending-count') count(@Req() r:any){return this.service.pendingCount(r.user);}
 @Get('requests') requests(@Req() r:any){return this.service.requests(r.user);}
 @Post('requests/:id/decision') decide(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.decide(r.user,id,b);}
 @Get(':week') get(@Req() r:any,@Param('week') week:string){return this.service.get(r.user,week);}
 @Put(':week') save(@Req() r:any,@Param('week') week:string,@Body() b:any){return this.service.save(r.user,week,b);}
 @Post(':week/request') request(@Req() r:any,@Param('week') week:string,@Body() b:any){return this.service.requestChange(r.user,week,b);}
 @Put(':week/attendance') attendance(@Req() r:any,@Param('week') week:string,@Body() b:any){return this.service.setAttendance(r.user,week,b);}
}
