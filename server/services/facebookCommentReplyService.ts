import { db } from "../db";
import { facebookSettings, facebookComments, businessAccounts, widgetSettings } from "@shared/schema";
import { eq, and, sql } from "drizzle-orm";
import { vectorSearchService } from "./vectorSearchService";
import { faqEmbeddingService } from "./faqEmbeddingService";
import { businessContextCache } from "./businessContextCache";
import { facebookService } from "./facebookService";
import { storage } from "../storage";
import type { FacebookSettings } from "@shared/schema";
import OpenAI from "openai";

interface CommentData {
  commentId: string;
  commentText: string;
  commenterId: string;
  commenterName?: string;
  postId?: string;
}

export class FacebookCommentReplyService {

  async processComment(
    settings: FacebookSettings,
    businessAccountId: string,
    commentData: CommentData
  ): Promise<{ success: boolean; reply?: string; error?: string; status: string }> {
    try {
      console.log(`[Facebook Comment Reply] Processing comment ${commentData.commentId} from ${commentData.commenterName || commentData.commenterId}`);

      if (settings.commentAutoReplyEnabled !== "true") {
        console.log(`[Facebook Comment Reply] Comment auto-reply disabled for business: ${businessAccountId}`);
        await this.storeComment(businessAccountId, commentData, null, null, "skipped");
        return { success: false, error: "Comment auto-reply is disabled", status: "skipped" };
      }

      if (settings.commentIgnoreOwnReplies === "true" && settings.pageId) {
        if (commentData.commenterId === settings.pageId) {
          console.log(`[Facebook Comment Reply] Ignoring own comment from page ${settings.pageId}`);
          return { success: false, error: "Own comment ignored", status: "skipped" };
        }
      }

      const existing = await facebookService.findCommentByFbId(businessAccountId, commentData.commentId);
      if (existing) {
        console.log(`[Facebook Comment Reply] Duplicate comment ${commentData.commentId} - skipping`);
        return { success: false, error: "Duplicate comment", status: "skipped" };
      }

      if (settings.commentReplyMode === "keyword_only") {
        const keywords = this.getKeywords(settings);
        if (keywords.length > 0) {
          const commentLower = commentData.commentText.toLowerCase();
          const matched = keywords.some(kw => commentLower.includes(kw.toLowerCase()));
          if (!matched) {
            console.log(`[Facebook Comment Reply] No keyword match for comment: "${commentData.commentText.substring(0, 50)}..."`);
            await this.storeComment(businessAccountId, commentData, null, null, "skipped");
            return { success: false, error: "No keyword match", status: "skipped" };
          }
          console.log(`[Facebook Comment Reply] Keyword match found in comment`);
        }
      }

      if (commentData.postId && settings.commentMaxRepliesPerPost) {
        const maxReplies = parseInt(settings.commentMaxRepliesPerPost, 10) || 50;
        const currentCount = await this.getReplyCountForPost(businessAccountId, commentData.postId);
        if (currentCount >= maxReplies) {
          console.log(`[Facebook Comment Reply] Max replies (${maxReplies}) reached for post ${commentData.postId}`);
          await this.storeComment(businessAccountId, commentData, null, null, "skipped");
          return { success: false, error: "Max replies per post reached", status: "skipped" };
        }
      }

      await this.storeComment(businessAccountId, commentData, null, null, "pending");

      const businessAccount = await db.query.businessAccounts.findFirst({
        where: eq(businessAccounts.id, businessAccountId)
      });

      if (!businessAccount) {
        await this.updateCommentStatus(businessAccountId, commentData.commentId, "failed", null, null);
        return { success: false, error: "Business account not found", status: "failed" };
      }

      const apiKey = businessAccount.openaiApiKey || process.env.OPENAI_API_KEY;
      if (!apiKey) {
        await this.updateCommentStatus(businessAccountId, commentData.commentId, "failed", null, null);
        return { success: false, error: "No OpenAI API key configured", status: "failed" };
      }

      const businessContext = await this.buildBusinessContext(businessAccountId, commentData.commentText);

      const delay = parseInt(settings.commentReplyDelay || "5", 10) * 1000;
      if (delay > 0) {
        console.log(`[Facebook Comment Reply] Waiting ${delay / 1000}s before replying...`);
        await new Promise(resolve => setTimeout(resolve, delay));
      }

      const aiReply = await this.generateCommentReply(
        apiKey,
        commentData.commentText,
        businessContext,
        businessAccount.name || "the business",
        commentData.commenterName
      );

      if (!aiReply) {
        await this.updateCommentStatus(businessAccountId, commentData.commentId, "failed", null, null);
        return { success: false, error: "Failed to generate AI response", status: "failed" };
      }

      const replyResult = await facebookService.replyToComment(settings, commentData.commentId, aiReply);

      if (!replyResult.success) {
        console.error(`[Facebook Comment Reply] Failed to post reply: ${replyResult.error}`);
        await this.updateCommentStatus(businessAccountId, commentData.commentId, "failed", aiReply, null);
        return { success: false, error: replyResult.error, status: "failed" };
      }

      await this.updateCommentStatus(businessAccountId, commentData.commentId, "replied", aiReply, replyResult.commentId || null);

      console.log(`[Facebook Comment Reply] Successfully replied to comment ${commentData.commentId}`);
      return { success: true, reply: aiReply, status: "replied" };

    } catch (error) {
      console.error(`[Facebook Comment Reply] Error:`, error);
      try {
        await this.updateCommentStatus(businessAccountId, commentData.commentId, "failed", null, null);
      } catch {}
      return { success: false, error: error instanceof Error ? error.message : "Unknown error", status: "failed" };
    }
  }

  private getKeywords(settings: FacebookSettings): string[] {
    if (!settings.commentTriggerKeywords) return [];
    try {
      const keywords = settings.commentTriggerKeywords;
      if (Array.isArray(keywords)) return keywords as string[];
      if (typeof keywords === "string") return JSON.parse(keywords);
      return [];
    } catch {
      return [];
    }
  }

  private async storeComment(
    businessAccountId: string,
    commentData: CommentData,
    replyText: string | null,
    replyCommentId: string | null,
    status: string
  ): Promise<void> {
    await facebookService.storeComment({
      businessAccountId,
      postId: commentData.postId || undefined,
      commentId: commentData.commentId,
      commentText: commentData.commentText,
      commenterName: commentData.commenterName || undefined,
      commenterId: commentData.commenterId || undefined,
      replyText: replyText || undefined,
      replyCommentId: replyCommentId || undefined,
      status,
    });
  }

  private async updateCommentStatus(
    businessAccountId: string,
    commentId: string,
    status: string,
    replyText: string | null,
    replyCommentId: string | null
  ): Promise<void> {
    const updateData: any = { status };
    if (replyText !== null) updateData.replyText = replyText;
    if (replyCommentId !== null) updateData.replyCommentId = replyCommentId;

    await db
      .update(facebookComments)
      .set(updateData)
      .where(
        and(
          eq(facebookComments.businessAccountId, businessAccountId),
          eq(facebookComments.commentId, commentId)
        )
      );
  }

  private async getReplyCountForPost(businessAccountId: string, postId: string): Promise<number> {
    const [result] = await db
      .select({ count: sql<number>`count(*)` })
      .from(facebookComments)
      .where(
        and(
          eq(facebookComments.businessAccountId, businessAccountId),
          eq(facebookComments.postId, postId),
          eq(facebookComments.status, "replied")
        )
      );
    return result?.count || 0;
  }

  private async buildBusinessContext(
    businessAccountId: string,
    commentText: string
  ): Promise<string> {
    let context = "";

    try {
      const cacheKey = `fb_comment_context_${businessAccountId}`;
      const cachedContext = await businessContextCache.getOrFetch(cacheKey, async () => {
        let staticContext = "";

        const [businessAccount, widgetSettingArr, trainingDocs] = await Promise.all([
          db.query.businessAccounts.findFirst({
            where: eq(businessAccounts.id, businessAccountId)
          }),
          db.select().from(widgetSettings).where(eq(widgetSettings.businessAccountId, businessAccountId)).limit(1),
          storage.getTrainingDocuments(businessAccountId)
        ]);

        if (businessAccount?.description) {
          staticContext += `BUSINESS OVERVIEW:\n${businessAccount.description}\n\n`;
        }

        if (trainingDocs && trainingDocs.length > 0) {
          const docSummaries = trainingDocs
            .slice(0, 5)
            .map(doc => `- ${doc.title}: ${(doc.content || "").substring(0, 500)}`)
            .join("\n");
          staticContext += `TRAINING DOCUMENTS:\n${docSummaries}\n\n`;
        }

        return staticContext;
      }, 300000);

      context = cachedContext || "";

      try {
        const searchResults = await vectorSearchService.search(businessAccountId, commentText, 3);
        if (searchResults && searchResults.length > 0) {
          context += "\nRELEVANT INFORMATION:\n";
          for (const result of searchResults) {
            context += `- ${result.content?.substring(0, 300) || ""}\n`;
          }
        }
      } catch {}

      try {
        const faqResults = await faqEmbeddingService.searchFAQs(businessAccountId, commentText, 3);
        if (faqResults && faqResults.length > 0) {
          context += "\nRELEVANT FAQs:\n";
          for (const faq of faqResults) {
            context += `Q: ${faq.question}\nA: ${faq.answer}\n\n`;
          }
        }
      } catch {}

    } catch (error) {
      console.error("[Facebook Comment Reply] Error building context:", error);
    }

    return context;
  }

  private async generateCommentReply(
    apiKey: string,
    commentText: string,
    businessContext: string,
    businessName: string,
    commenterName?: string
  ): Promise<string | null> {
    try {
      const openai = new OpenAI({ apiKey });

      const systemPrompt = `You are a social media assistant for "${businessName}". You reply to public Facebook comments on behalf of the business.

IMPORTANT GUIDELINES:
- Keep replies SHORT (1-3 sentences max) — this is a public comment, not a DM
- Be warm, professional, and brand-appropriate
- Never share sensitive business details publicly
- If the comment asks detailed questions, invite them to message the page for more info
- Use a natural, conversational tone — avoid sounding robotic
- Do NOT use hashtags unless the brand typically does
- Do NOT start with "Hi [name]!" every time — vary your openings
- If the comment is just an emoji or a simple "nice", keep your reply equally brief
- If the comment is negative or a complaint, be empathetic and offer to help via DM
- Never argue or be defensive

${businessContext ? `\nBUSINESS CONTEXT:\n${businessContext}` : ""}`;

      const userPrompt = commenterName
        ? `Facebook user ${commenterName} commented: "${commentText}"\n\nWrite a brief, appropriate reply.`
        : `Someone commented: "${commentText}"\n\nWrite a brief, appropriate reply.`;

      const response = await openai.chat.completions.create({
        model: "gpt-4o-mini",
        messages: [
          { role: "system", content: systemPrompt },
          { role: "user", content: userPrompt },
        ],
        max_tokens: 200,
        temperature: 0.7,
      });

      return response.choices[0]?.message?.content?.trim() || null;
    } catch (error) {
      console.error("[Facebook Comment Reply] AI generation error:", error);
      return null;
    }
  }
}

export const facebookCommentReplyService = new FacebookCommentReplyService();
