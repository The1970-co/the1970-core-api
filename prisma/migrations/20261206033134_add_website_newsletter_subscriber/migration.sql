-- CreateTable
CREATE TABLE "WebsiteNewsletterSubscriber" (
    "id" TEXT NOT NULL,
    "email" TEXT NOT NULL,
    "language" TEXT NOT NULL DEFAULT 'vi',
    "status" TEXT NOT NULL DEFAULT 'SUBSCRIBED',
    "source" TEXT NOT NULL DEFAULT 'product-footer',
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "unsubscribedAt" TIMESTAMP(3),

    CONSTRAINT "WebsiteNewsletterSubscriber_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE UNIQUE INDEX "WebsiteNewsletterSubscriber_email_key" ON "WebsiteNewsletterSubscriber"("email");

-- CreateIndex
CREATE INDEX "WebsiteNewsletterSubscriber_status_createdAt_idx" ON "WebsiteNewsletterSubscriber"("status", "createdAt");
