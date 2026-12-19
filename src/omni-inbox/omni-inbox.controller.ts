import {
  Body,
  Controller,
  Delete,
  ForbiddenException,
  Get,
  Param,
  Patch,
  Post,
  Query,
  Request,
  Sse,
  UploadedFile,
  UseGuards,
  UseInterceptors,
} from "@nestjs/common";
import { FileInterceptor } from "@nestjs/platform-express";
import { JwtGuard } from "../auth/jwt.guard";
import { PermissionGuard } from "../auth/guards/permission.guard";
import {
  RequireAnyPermissions,
  RequirePermissions,
} from "../auth/decorators/require-permissions.decorator";
import { PERMISSIONS } from "../auth/constants/permissions";
import { OmniInboxService } from "./omni-inbox.service";
import { OmniInboxRealtimeService } from "./omni-inbox.realtime";
import { ListConversationsDto } from "./dto/list-conversations.dto";
import {
  AssignConversationDto,
  CreateNoteDto,
  CreateNoteTemplateDto,
  UpdateNoteTemplateDto,
  CreateQuickOrderDto,
  SendMessageDto,
  UpdateConversationStatusDto,
  UpdateTagsDto,
} from "./dto/omni-inbox-actions.dto";

@Controller("omni-inbox")
export class OmniInboxController {
  constructor(
    private readonly service: OmniInboxService,
    private readonly realtime: OmniInboxRealtimeService,
  ) {}

  private assertAdmin(user?: any) {
    const roles = [
      user?.role,
      user?.roleName,
      user?.activeRole,
      ...(Array.isArray(user?.roles) ? user.roles : []),
    ]
      .map((value) => String(value || "").trim().toUpperCase())
      .filter(Boolean);

    if (!roles.includes("OWNER") && !roles.includes("ADMIN")) {
      throw new ForbiddenException(
        "Chỉ Admin hoặc Owner được thay đổi cài đặt ghi chú.",
      );
    }
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("meta/posts")
  @RequireAnyPermissions("omni_inbox.view", PERMISSIONS.MENU_OMNI_MESSAGES)
  listFacebookPosts(@Query("after") after?: string, @Query("since") since?: string, @Query("until") until?: string) {
    return this.service.listFacebookPosts(after, since, until);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("meta/posts/:id/comments")
  @RequireAnyPermissions("omni_inbox.view", PERMISSIONS.MENU_OMNI_MESSAGES)
  listFacebookPostComments(@Param("id") id: string, @Query("after") after: string, @Request() req: any) {
    return this.service.listFacebookPostComments(id, after, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("conversations")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  listConversations(
    @Query() query: ListConversationsDto,
    @Query("tag") tag?: string,
    @Query("unread") unread?: string,
    @Query("readUnanswered") readUnanswered?: string,
    @Query("workspace") workspace?: string,
  ) {
    return this.service.listConversations({ ...query, tag, unread, readUnanswered, workspace });
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("conversations/:id")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  getConversation(@Param("id") id: string) {
    return this.service.getConversation(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("conversations/:id/messages")
  @RequirePermissions("omni_inbox.reply")
  sendMessage(
    @Param("id") id: string,
    @Body() dto: SendMessageDto,
    @Request() req: any,
  ) {
    return this.service.sendMessage(id, dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("attachments/upload")
  @RequirePermissions("omni_inbox.reply")
  @UseInterceptors(FileInterceptor("file"))
  uploadAttachment(
    @UploadedFile() file: Express.Multer.File,
    @Request() req: any,
  ) {
    return this.service.uploadAttachment(file, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("conversations/:id/assign")
  @RequirePermissions("omni_inbox.assign")
  assign(
    @Param("id") id: string,
    @Body() dto: AssignConversationDto,
    @Request() req: any,
  ) {
    return this.service.assignConversation(id, dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("conversations/:id/status")
  @RequirePermissions("omni_inbox.close")
  updateStatus(
    @Param("id") id: string,
    @Body() dto: UpdateConversationStatusDto,
  ) {
    return this.service.updateStatus(id, dto.status);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("conversations/:id/tags")
  @RequirePermissions("omni_inbox.tags.manage")
  updateTags(@Param("id") id: string, @Body() dto: UpdateTagsDto) {
    return this.service.updateTags(id, dto.tags);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("conversations/:id/notes")
  @RequirePermissions("omni_inbox.notes.manage")
  createNote(
    @Param("id") id: string,
    @Body() dto: CreateNoteDto,
    @Request() req: any,
  ) {
    return this.service.createNote(id, dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("conversations/:id/notes/:noteId")
  @RequirePermissions("omni_inbox.notes.manage")
  updateNote(
    @Param("id") id: string,
    @Param("noteId") noteId: string,
    @Body() dto: { note: string },
    @Request() req: any,
  ) {
    return this.service.updateNote(id, noteId, dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Delete("conversations/:id/notes/:noteId")
  @RequirePermissions("omni_inbox.notes.manage")
  deleteNote(@Param("id") id: string, @Param("noteId") noteId: string) {
    return this.service.deleteNote(id, noteId);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("messages/:messageId/refresh-attachment")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  refreshMessageAttachment(@Param("messageId") messageId: string) {
    return this.service.refreshMessageAttachment(messageId);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("conversations/:id/read")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  markRead(@Param("id") id: string) {
    return this.service.markRead(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("conversations/:id/unread")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  markUnread(@Param("id") id: string) {
    return this.service.markUnread(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("conversations/:id/refresh-profile")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  refreshConversationProfile(@Param("id") id: string) {
    return this.service.refreshConversationProfile(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("customers/refresh-profiles")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  refreshMissingCustomerProfiles(@Query("limit") limit?: string) {
    return this.service.refreshMissingCustomerProfiles(Number(limit || 50));
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("meta/connection")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  getMetaConnection() {
    return this.service.getMetaConnectionStatus();
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("meta/subscribe-page")
  @RequireAnyPermissions(
    "omni_inbox.close",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  subscribeMetaPage() {
    return this.service.subscribeConfiguredPage();
  }


  @UseGuards(JwtGuard, PermissionGuard)
  @Get("tag-templates")
  @RequireAnyPermissions("omni_inbox.tags.manage", "omni_inbox.settings")
  listTagTemplates(@Query("includeInactive") includeInactive?: string) {
    return this.service.listTagTemplates(
      ["1", "true", "yes"].includes(
        String(includeInactive || "").toLowerCase(),
      ),
    );
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("tag-templates")
  @RequireAnyPermissions("omni_inbox.tags.manage", "omni_inbox.settings")
  createTagTemplate(@Body() dto: any, @Request() req: any) {
    return this.service.createTagTemplate(dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("tag-templates/:id")
  @RequireAnyPermissions("omni_inbox.tags.manage", "omni_inbox.settings")
  updateTagTemplate(@Param("id") id: string, @Body() dto: any) {
    return this.service.updateTagTemplate(id, dto);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Delete("tag-templates/:id")
  @RequireAnyPermissions("omni_inbox.tags.manage", "omni_inbox.settings")
  deleteTagTemplate(@Param("id") id: string) {
    return this.service.deleteTagTemplate(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("note-templates")
  @RequireAnyPermissions("omni_inbox.notes.manage", "omni_inbox.settings")
  listNoteTemplates(@Query("includeInactive") includeInactive?: string) {
    return this.service.listNoteTemplates(["1", "true", "yes"].includes(String(includeInactive || "").toLowerCase()));
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("note-templates")
  @RequirePermissions("omni_inbox.settings")
  createNoteTemplate(@Body() dto: CreateNoteTemplateDto, @Request() req: any) {
    this.assertAdmin(req.user);
    return this.service.createNoteTemplate(dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("note-templates/:id")
  @RequirePermissions("omni_inbox.settings")
  updateNoteTemplate(
    @Param("id") id: string,
    @Body() dto: UpdateNoteTemplateDto,
    @Request() req: any,
  ) {
    this.assertAdmin(req.user);
    return this.service.updateNoteTemplate(id, dto);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Delete("note-templates/:id")
  @RequirePermissions("omni_inbox.settings")
  deleteNoteTemplate(@Param("id") id: string, @Request() req: any) {
    this.assertAdmin(req.user);
    return this.service.deleteNoteTemplate(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("conversations/:id/quick-orders")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  listConversationQuickOrders(@Param("id") id: string) {
    return this.service.listConversationQuickOrders(id);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("conversations/:id/quick-orders")
  @RequireAnyPermissions("omni_inbox.create_order", PERMISSIONS.ORDERS_CREATE)
  createQuickOrder(@Param("id") id: string, @Body() dto: CreateQuickOrderDto, @Request() req: any) {
    return this.service.createQuickOrder(id, dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("conversations/:id/quick-orders/:orderId/cancel")
  @RequireAnyPermissions("omni_inbox.create_order", PERMISSIONS.ORDERS_CANCEL)
  cancelQuickOrder(@Param("id") id: string, @Param("orderId") orderId: string, @Request() req: any) {
    return this.service.cancelQuickOrder(id, orderId, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Delete("conversations/:id/quick-orders/:orderId")
  @RequireAnyPermissions("omni_inbox.create_order", PERMISSIONS.ORDERS_DELETE)
  deleteQuickOrder(@Param("id") id: string, @Param("orderId") orderId: string, @Request() req: any) {
    return this.service.deleteQuickOrder(id, orderId, req.user);
  }


  @UseGuards(JwtGuard, PermissionGuard)
  @Post("presence/heartbeat")
  @RequireAnyPermissions(
    "omni_inbox.view",
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  heartbeat(@Body() dto: any, @Request() req: any) {
    return this.service.heartbeat(req.user, dto);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("assignment/settings")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_ASSIGNMENT_VIEW,
    PERMISSIONS.OMNI_ASSIGNMENT_MANAGE,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  getAssignmentSettings() {
    return this.service.getAssignmentSettings();
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("assignment/settings")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_ASSIGNMENT_MANAGE,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  updateAssignmentSettings(@Body() dto: any, @Request() req: any) {
    return this.service.updateAssignmentSettings(dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("assignment/report")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_REPORTS_VIEW,
    PERMISSIONS.OMNI_ASSIGNMENT_VIEW,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  getAssignmentReport(
    @Query("from") from: string | undefined,
    @Query("to") to: string | undefined,
    @Query("branchId") branchId: string | undefined,
    @Query("staffId") staffId: string | undefined,
    @Query("channel") channel: string | undefined,
    @Query("assignmentType") assignmentType: string | undefined,
    @Request() req: any,
  ) {
    return this.service.getAssignmentReport({
      from,
      to,
      branchId,
      staffId,
      channel,
      assignmentType,
    });
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("assignment/history")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_ASSIGNMENT_VIEW,
    PERMISSIONS.OMNI_ASSIGNMENT_MANAGE,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  listAssignmentHistory(@Query("limit") limit: string | undefined) {
    return this.service.listAssignmentHistory(Number(limit || 100));
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Get("quick-replies")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_QUICK_REPLIES_VIEW,
    PERMISSIONS.OMNI_MESSAGES_VIEW,
    PERMISSIONS.MENU_OMNI_MESSAGES,
  )
  listQuickReplies(@Query("includeInactive") includeInactive?: string) {
    return this.service.listQuickReplyTemplates(
      ["1", "true", "yes"].includes(
        String(includeInactive || "").toLowerCase(),
      ),
    );
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Post("quick-replies")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_QUICK_REPLIES_CREATE,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  createQuickReply(@Body() dto: any, @Request() req: any) {
    return this.service.createQuickReplyTemplate(dto, req.user);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Patch("quick-replies/:id")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_QUICK_REPLIES_EDIT,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  updateQuickReply(
    @Param("id") id: string,
    @Body() dto: any,
  ) {
    return this.service.updateQuickReplyTemplate(id, dto);
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Delete("quick-replies")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_QUICK_REPLIES_DELETE_ALL,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  deleteAllQuickReplies() {
    return this.service.deleteAllQuickReplyTemplates();
  }

  @UseGuards(JwtGuard, PermissionGuard)
  @Delete("quick-replies/:id")
  @RequireAnyPermissions(
    PERMISSIONS.OMNI_QUICK_REPLIES_DELETE,
    PERMISSIONS.OMNI_MESSAGES_MANAGE,
  )
  deleteQuickReply(@Param("id") id: string) {
    return this.service.deleteQuickReplyTemplate(id);
  }

  /**
   * 1 kết nối SSE duy nhất cho cả màn Inbox.
   * Không poll liên tục → giảm request và egress Railway.
   */
  @Sse("events")
  events() {
    return this.realtime.stream();
  }
}
