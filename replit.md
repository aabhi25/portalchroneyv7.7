# AI Chroney

## Overview
AI Chroney is a full-stack AI workspace application built with Express.js backend and React frontend. It integrates with Shopify, WooCommerce, and other platforms and includes features like AI chat, voice services, and product management.

## Architecture
- **Frontend**: React 18 + TypeScript + Vite (with Tailwind CSS, Radix UI, shadcn/ui)
- **Backend**: Express.js + TypeScript (tsx for dev, esbuild for production)
- **Database**: PostgreSQL with Drizzle ORM + pgvector extension
- **Build**: Vite for frontend, esbuild for backend bundling

## Project Structure
- `client/` - React frontend (Vite)
- `server/` - Express backend
- `shared/` - Shared types and schema (Drizzle schema in `shared/schema.ts`)
- `dist/` - Build output
- `public/` - Static files (widget scripts, avatars)
- `attached_assets/` - Generated images and assets

## Key Commands
- `npm run dev` - Start development server (port 5000)
- `npm run build` - Build for production
- `npm run start` - Start production server
- `npm run db:push` - Push database schema changes

## Database
- PostgreSQL with pgvector extension enabled
- Schema managed via Drizzle ORM (`shared/schema.ts`)
- Config: `drizzle.config.ts`

## Default Credentials
- Superadmin: username `admin` (password set on first run, change immediately)

## Environment
- `DATABASE_URL` - PostgreSQL connection string
- `COOKIE_SECRET` - Session cookie secret (required in production)
- `ENCRYPTION_KEY` - For secure credential storage (required in production)

## Master AI Settings (Superadmin — Chat APIs)
Superadmins can configure global AI provider keys at `/super-admin/chat-apis`:
- **Primary provider**: OpenAI or Google Gemini, with API key and model selection
- **Fallback provider**: Independently configured — triggered automatically on 401/429/500/503 errors
- **Master override**: When enabled, all business accounts use the master keys instead of their own
- Gemini uses OpenAI-compatible endpoint (`https://generativelanguage.googleapis.com/v1beta/openai/`) so the same OpenAI SDK handles both providers
- All keys stored AES-256-GCM encrypted in the `master_ai_settings` table (singleton row, id=1)
- Key implementation: `server/storage.ts` (`getMasterAiSettings`, `upsertMasterAiSettings`), `server/llamaService.ts` (`getProviderClient`, `callWithFallback`), routes at `server/routes.ts` (`GET/PUT /api/super-admin/master-ai-settings`)

## Widget Pill/Launcher Offset
- Configurable bottom and side offset for the chatbot pill/launcher position
- Schema: `pill_bottom_offset` and `pill_side_offset` columns in `widget_settings` table (numeric, default 20px)
- Admin UI: Sliders in Widget Settings → "Widget Size & Position" card (0-200px range, step 5)
- Applied in `public/widget.js` across all widget states: pill, open chat iframe, voice orb, mobile/tablet responsive, conversation starters
- Files: `shared/schema.ts`, `client/src/pages/WidgetSettings.tsx`, `public/widget.js`, `server/routes.ts`

## Instagram Comment Auto-Reply
- AI-powered auto-reply to Instagram post comments via Graph API v21.0
- Schema: 6 new columns in `instagram_settings` (commentAutoReplyEnabled, commentReplyMode, commentTriggerKeywords, commentReplyDelay, commentMaxRepliesPerPost, commentIgnoreOwnReplies) + new `instagram_comments` table for history
- Webhook: POST `/api/instagram/webhook` handles both `messaging` (DMs) and `changes.comments` (comment) events
- Service: `server/services/instagramCommentReplyService.ts` — processes comments with dedup, keyword filtering, rate limiting, configurable delay, AI reply generation (gpt-4o-mini, comment-appropriate tone), and posts reply via `POST /{comment-id}/replies`
- API: `GET /api/instagram/comments` (paginated history with status filter + stats)
- Settings API: PUT `/api/instagram/settings` accepts all new comment fields
- Frontend: "Comment Replies" card on Instagram landing page → `/admin/instagram-comments` (history page with stats cards, status filter, pagination); Comment Auto-Reply settings card in Instagram Config page
- Meta Dashboard requirement: Must subscribe to `comments` webhook field in Instagram Webhooks

## Facebook AI Agent
- Full Facebook AI Agent mirroring the Instagram AI Agent architecture
- Schema: `facebookEnabled` column on `businessAccounts` + 8 new tables: `facebook_settings`, `facebook_messages`, `facebook_comments`, `facebook_flows`, `facebook_flow_steps`, `facebook_flow_sessions`, `facebook_leads`, `facebook_lead_fields`
- Services: `server/services/facebookService.ts` (core API client), `facebookAutoReplyService.ts` (DM auto-reply), `facebookCommentReplyService.ts` (comment auto-reply), `facebookFlowService.ts` (conversation flows)
- Webhook: `GET/POST /api/facebook/webhook` — handles DM messages (`entry[].messaging[]`) and post comments (`entry[].changes[]` with `field=feed`)
- API routes: settings CRUD, conversations, leads, comments, flows (all under `/api/facebook/*`)
- Frontend pages: FacebookHome, FacebookSettings, FacebookConversations, FacebookLeads, FacebookFlows, FacebookInsights, FacebookComments, FacebookCommentSettings (all under `/admin/facebook*`)
- Sidebar: "Facebook" nav item with blue gradient, conditionally rendered based on `facebookEnabled` flag
- SuperAdmin: Facebook AI Agent toggle in Product Features dialog + blue badge in accounts table
- Meta Dashboard requirements: Add Messenger product, connect Facebook Page, generate Page Access Token, subscribe to webhooks (`messages`, `messaging_postbacks`, `feed`), permissions: `pages_messaging`, `pages_manage_metadata`, `pages_read_engagement`, `pages_manage_engagement`
- Key difference from Instagram: uses `pageId` + `pageAccessToken` instead of `igAccountId` + `igAccessToken`; comment replies use `POST /{comment-id}/comments` (not `/replies`); user profile returns `first_name`/`last_name` (not `username`)

## LeadSquared URL Rules
- Manual URL-to-value mapping rules that override AI extraction for specific URLs
- Schema: `leadsquared_url_rules` table (id, businessAccountId, urlPattern, university, product, isEnabled, createdAt) with unique constraint on (urlPattern, businessAccountId)
- Priority: URL rules are checked first in `extractProductFromUrl()` before cache lookup or AI call
- Matching: Case-insensitive, trailing-slash normalized, supports partial URL matching (contains)
- API: `GET/POST /api/leadsquared/url-rules`, `PUT/DELETE /api/leadsquared/url-rules/:id` (all scoped by businessAccountId)
- Storage: `getUrlRules`, `createUrlRule`, `updateUrlRule`, `deleteUrlRule`, `getUrlRuleByUrl` in `server/storage.ts`
- UI: URL Rules table within the AI URL Extraction card on the LeadSquared settings page, with add/edit/delete/toggle per rule
- LeadSquared settings page: Redesigned as card-based dashboard with 4 feature cards (Connection, Auto-Sync, Field Mappings, AI URL Extraction)

## Salesforce CRM Integration
- Full Salesforce CRM integration mirroring the LeadSquared integration architecture
- **Auth**: OAuth2 Username-Password flow (`POST {loginUrl}/services/oauth2/token`) — no browser redirect needed
- **API**: Salesforce REST API v58.0 — `POST /services/data/v58.0/sobjects/Lead/` to create, `PATCH` to update
- **Schema**: New columns on `business_accounts` (`salesforceEnabled`, `salesforceClientId`, `salesforceClientSecret` encrypted, `salesforceUsername`, `salesforcePassword` encrypted, `salesforceEnvironment`, `salesforceInstanceUrl`); sync tracking on `leads` (`salesforceSyncStatus`, `salesforceSyncedAt`, `salesforceLeadId`, `salesforceSyncError`); new `salesforce_field_mappings` table
- **Service**: `server/services/salesforceService.ts` — `SalesforceService` class with `authenticate()`, `testConnection()`, `createLeadWithMappings()`, `updateLeadWithMappings()`, `buildAttributesFromMappings()`; `DEFAULT_SALESFORCE_FIELD_MAPPINGS` array for seed data
- **Storage**: `getSalesforceFieldMappings`, `getSalesforceFieldMapping`, `createSalesforceFieldMapping`, `updateSalesforceFieldMapping`, `deleteSalesforceFieldMapping`, `seedDefaultSalesforceFieldMappings` in `server/storage.ts`
- **Routes** (`server/routes.ts`): `GET/POST /api/salesforce/settings`, `POST /api/salesforce/test-connection`, `GET/POST/PUT/DELETE /api/salesforce/field-mappings`, `POST /api/salesforce/field-mappings/seed-defaults`, `POST /api/salesforce/sync-lead/:leadId`, `POST /api/salesforce/sync-all`
- **Auto-sync**: Wired alongside LeadSquared in the widget lead capture route — fires in background when `salesforceEnabled === 'true'` and credentials are present
- **Frontend**: `client/src/pages/SalesforceSettings.tsx` at `/admin/salesforce` — same 3-section card dashboard as LeadSquared (Connection Settings, Auto-Sync, Field Mappings); back button → `/admin/crm`
- **CRM page**: Salesforce card added to `CRMIntegrations.tsx` next to LeadSquared card
- **AdminLeads**: Salesforce sync status icons (blue ✓ / red ✗) shown alongside LeadSquared icons; "Sync to Salesforce" / "Retry SF Sync" dropdown items (only visible when Salesforce is enabled)
- **Navigation**: `/admin/salesforce` added to App.tsx routes + AppSidebar "More" tab isActive condition
- Default field mappings: `LastName` (lead.name), `FirstName` (lead.name), `Email` (lead.email), `Phone` (lead.phone), `Company` (custom: "Unknown"), `LeadSource` (custom: "Chroney Chat"), `City` (session.city)

## WhatsApp Number Whitelist
- Allows businesses to restrict WhatsApp AI agent responses to only whitelisted phone numbers
- When enabled, non-whitelisted numbers are silently ignored at the webhook level (no message storage, no flow, no AI reply)
- Schema: `whatsapp_whitelist` table (id, businessAccountId, phoneNumber, label, createdAt) with unique constraint on (businessAccountId, phoneNumber); `whitelist_enabled` column in `whatsapp_settings`
- API: `GET/POST/DELETE /api/whatsapp/whitelist`, `POST /api/whatsapp/whitelist/bulk`
- Webhook gate: in MSG91 webhook handler (`server/routes.ts`), checks whitelist after senderPhone normalization and dedup
- UI: Dedicated "Whitelist" card on WhatsApp landing page → navigates to `/admin/whatsapp-whitelist` with toggle, single/bulk add, and number list management
- Default: disabled (all numbers processed as normal)
