import OpenAI from "openai";
import { db } from "../db";
import { 
  whatsappSettings, 
  whatsappLeads,
  businessAccounts,
  widgetSettings,
  type WhatsappSettings,
  type InsertWhatsappLead
} from "@shared/schema";
import { eq, and, desc } from "drizzle-orm";
import { vectorSearchService } from "./vectorSearchService";
import { faqEmbeddingService } from "./faqEmbeddingService";
import { businessContextCache, BusinessContextCache } from "./businessContextCache";
import { buildLeadTrainingPrompt, buildPhoneValidationOverride } from "./leadTrainingPrompt";
import { storage } from "../storage";

interface ConversationMessage {
  role: "user" | "assistant";
  content: string;
  timestamp: Date;
}

export class WhatsappAutoReplyService {
  private senderLocks: Map<string, Promise<any>> = new Map();

  private async withSenderLock<T>(senderKey: string, fn: () => Promise<T>): Promise<T> {
    const existing = this.senderLocks.get(senderKey) || Promise.resolve();
    const next = existing.then(() => fn(), () => fn());
    this.senderLocks.set(senderKey, next);
    next.finally(() => {
      if (this.senderLocks.get(senderKey) === next) {
        this.senderLocks.delete(senderKey);
      }
    });
    return next;
  }

  async generateAndSendReply(
    businessAccountId: string,
    senderPhone: string,
    userMessage: string,
    incomingMessageUuid?: string
  ): Promise<{ success: boolean; reply?: string; error?: string }> {
    const senderKey = `${businessAccountId}:${senderPhone}`;
    return this.withSenderLock(senderKey, () => this._generateAndSendReply(businessAccountId, senderPhone, userMessage, incomingMessageUuid));
  }

  private async _generateAndSendReply(
    businessAccountId: string,
    senderPhone: string,
    userMessage: string,
    incomingMessageUuid?: string
  ): Promise<{ success: boolean; reply?: string; error?: string }> {
    const timings: Record<string, number> = {};
    const startTime = Date.now();
    try {
      console.log(`[WhatsApp Auto-Reply] Processing message from ${senderPhone}`);
      
      // Fetch fresh settings to ensure we have latest configuration
      const [settings] = await db
        .select()
        .from(whatsappSettings)
        .where(eq(whatsappSettings.businessAccountId, businessAccountId))
        .limit(1);
        
      if (!settings) {
        console.error(`[WhatsApp Auto-Reply] No WhatsApp settings found for business: ${businessAccountId}`);
        return { success: false, error: "WhatsApp settings not configured" };
      }
      
      if (settings.autoReplyEnabled !== "true") {
        console.log(`[WhatsApp Auto-Reply] Auto-reply disabled for business: ${businessAccountId}`);
        return { success: false, error: "Auto-reply is disabled" };
      }
      
      const businessAccount = await db.query.businessAccounts.findFirst({
        where: eq(businessAccounts.id, businessAccountId)
      });
      
      if (!businessAccount) {
        console.error(`[WhatsApp Auto-Reply] Business account not found: ${businessAccountId}`);
        return { success: false, error: "Business account not found" };
      }

      const apiKey = businessAccount.openaiApiKey || process.env.OPENAI_API_KEY;
      if (!apiKey) {
        console.error(`[WhatsApp Auto-Reply] No OpenAI API key available`);
        return { success: false, error: "No OpenAI API key configured" };
      }

      timings.settingsFetch = Date.now() - startTime;

      let t = Date.now();
      const conversationHistory = await this.getConversationHistory(businessAccountId, senderPhone);
      timings.conversationHistory = Date.now() - t;
      
      t = Date.now();
      const { context: businessContext, widgetCustomInstructions, leadTrainingConfig } = await this.buildBusinessContext(businessAccountId, userMessage);
      timings.businessContext = Date.now() - t;
      
      const combinedInstructions = [
        settings.useMasterTraining !== "false" ? widgetCustomInstructions : null,
        settings.customPrompt
      ].filter(Boolean).join('\n\n');

      const effectiveLeadTraining = settings.useLeadTraining !== "false" ? leadTrainingConfig : null;
      
      if (settings.useMasterTraining === "false") {
        console.log(`[WhatsApp Auto-Reply] Master training disabled — skipping custom instructions`);
      }
      if (settings.useLeadTraining === "false") {
        console.log(`[WhatsApp Auto-Reply] Lead training disabled — skipping lead training config`);
      }

      t = Date.now();
      const aiReply = await this.generateAIResponse(
        apiKey,
        userMessage,
        conversationHistory,
        businessContext,
        combinedInstructions || undefined,
        businessAccount.name || "the business",
        businessAccount.description || undefined,
        effectiveLeadTraining
      );
      timings.aiGeneration = Date.now() - t;
      
      if (!aiReply) {
        console.log(`[WhatsApp Auto-Reply] [Timing] ${JSON.stringify(timings)} total=${Date.now() - startTime}ms`);
        return { success: false, error: "Failed to generate AI response" };
      }
      
      let processedReply = aiReply;
      
      if (this.isDeflectionResponse(processedReply)) {
        console.log(`[WhatsApp Auto-Reply] Deflection detected, stripping [[FALLBACK]] marker`);
      }
      processedReply = this.stripFallbackMarker(processedReply);
      
      t = Date.now();
      const sendResult = await this.sendWhatsAppMessage(
        settings,
        senderPhone,
        processedReply,
        incomingMessageUuid
      );
      timings.msg91Send = Date.now() - t;
      
      if (!sendResult.success) {
        console.error(`[WhatsApp Auto-Reply] Failed to send message: ${sendResult.error}`);
        console.log(`[WhatsApp Auto-Reply] [Timing] ${JSON.stringify(timings)} total=${Date.now() - startTime}ms`);
        return { success: false, error: sendResult.error };
      }
      
      await this.storeOutgoingMessage(businessAccountId, senderPhone, processedReply);
      
      timings.total = Date.now() - startTime;
      console.log(`[WhatsApp Auto-Reply] [Timing] ${JSON.stringify(timings)} total=${timings.total}ms`);
      console.log(`[WhatsApp Auto-Reply] Successfully sent reply to ${senderPhone}`);
      return { success: true, reply: processedReply };
      
    } catch (error) {
      console.error(`[WhatsApp Auto-Reply] Error:`, error);
      return { success: false, error: error instanceof Error ? error.message : "Unknown error" };
    }
  }

  private async getConversationHistory(
    businessAccountId: string, 
    senderPhone: string
  ): Promise<ConversationMessage[]> {
    const recentMessages = await db
      .select({
        rawMessage: whatsappLeads.rawMessage,
        direction: whatsappLeads.direction,
        receivedAt: whatsappLeads.receivedAt
      })
      .from(whatsappLeads)
      .where(
        and(
          eq(whatsappLeads.businessAccountId, businessAccountId),
          eq(whatsappLeads.senderPhone, senderPhone)
        )
      )
      .orderBy(desc(whatsappLeads.receivedAt))
      .limit(10);
    
    return recentMessages
      .reverse()
      .filter(msg => msg.rawMessage)
      .map(msg => ({
        role: (msg.direction === "outgoing" ? "assistant" : "user") as "user" | "assistant",
        content: msg.rawMessage || "",
        timestamp: msg.receivedAt
      }));
  }

  private async buildBusinessContext(
    businessAccountId: string,
    userMessage: string
  ): Promise<{ context: string; widgetCustomInstructions: string | null; leadTrainingConfig: any | null }> {
    let context = "";
    let widgetCustomInstructions: string | null = null;
    let leadTrainingConfig: any | null = null;
    
    console.log(`[WhatsApp Auto-Reply] Building comprehensive business context for: ${businessAccountId}`);
    
    try {
      // CACHED: Static business context (business description, widget settings)
      // Uses same businessContextCache as chatbot with 5-min TTL
      const cacheKey = BusinessContextCache.KEYS.WA_BUSINESS_CONTEXT(businessAccountId);
      const cachedStaticContext = await businessContextCache.getOrFetch(cacheKey, async () => {
        let staticContext = "";
        let cachedCustomInstructions: string | null = null;
        
        const parallelLoadStart = Date.now();
        const [
          businessAccountResult,
          widgetSettingResult,
          websiteContentResult,
          analyzedPagesResult,
          trainingDocsResult
        ] = await Promise.allSettled([
          db.query.businessAccounts.findFirst({
            where: eq(businessAccounts.id, businessAccountId)
          }),
          db.select().from(widgetSettings).where(eq(widgetSettings.businessAccountId, businessAccountId)).limit(1),
          (async () => {
            const { websiteAnalysisService } = await import("../websiteAnalysisService");
            return await websiteAnalysisService.getAnalyzedContent(businessAccountId);
          })(),
          storage.getAnalyzedPages(businessAccountId),
          storage.getTrainingDocuments(businessAccountId)
        ]);
        
        console.log(`[WhatsApp Auto-Reply] [CACHE MISS] Parallel data loading completed in ${Date.now() - parallelLoadStart}ms`);
        
        const businessAccount = businessAccountResult.status === 'fulfilled' ? businessAccountResult.value : null;
        const widgetSettingArr = widgetSettingResult.status === 'fulfilled' ? widgetSettingResult.value : [];
        const websiteContent = websiteContentResult.status === 'fulfilled' ? websiteContentResult.value : null;
        const analyzedPages = analyzedPagesResult.status === 'fulfilled' ? analyzedPagesResult.value : [];
        const trainingDocs = trainingDocsResult.status === 'fulfilled' ? trainingDocsResult.value : [];
        
        if (businessAccount?.description) {
          staticContext += `BUSINESS OVERVIEW:\n${businessAccount.description}\n\n`;
          console.log(`[WhatsApp Auto-Reply] [CACHE MISS] Added business description (${businessAccount.description.length} chars)`);
        }
        
        const widgetSetting = widgetSettingArr[0];
        if (widgetSetting?.customInstructions) {
          cachedCustomInstructions = widgetSetting.customInstructions;
          console.log(`[WhatsApp Auto-Reply] [CACHE MISS] Found widget custom instructions (${cachedCustomInstructions.length} chars)`);
        }
        
        try {
          if (websiteContent) {
            staticContext += `BUSINESS KNOWLEDGE (from website analysis):\n`;
            staticContext += `You have comprehensive knowledge about this business extracted from their website.\n\n`;
            if (websiteContent.businessName) staticContext += `Business Name: ${websiteContent.businessName}\n\n`;
            if (websiteContent.businessDescription) staticContext += `About: ${websiteContent.businessDescription}\n\n`;
            if (websiteContent.targetAudience) staticContext += `Target Audience: ${websiteContent.targetAudience}\n\n`;
            if (websiteContent.mainProducts && websiteContent.mainProducts.length > 0) {
              staticContext += `Main Products:\n${websiteContent.mainProducts.map((p: string) => `- ${p}`).join('\n')}\n\n`;
            }
            if (websiteContent.mainServices && websiteContent.mainServices.length > 0) {
              staticContext += `Main Services:\n${websiteContent.mainServices.map((s: string) => `- ${s}`).join('\n')}\n\n`;
            }
            if (websiteContent.keyFeatures && websiteContent.keyFeatures.length > 0) {
              staticContext += `Key Features:\n${websiteContent.keyFeatures.map((f: string) => `- ${f}`).join('\n')}\n\n`;
            }
            if (websiteContent.uniqueSellingPoints && websiteContent.uniqueSellingPoints.length > 0) {
              staticContext += `Unique Selling Points:\n${websiteContent.uniqueSellingPoints.map((u: string) => `- ${u}`).join('\n')}\n\n`;
            }
            if (websiteContent.contactInfo && (websiteContent.contactInfo.email || websiteContent.contactInfo.phone || websiteContent.contactInfo.address)) {
              staticContext += `Contact Information:\n`;
              if (websiteContent.contactInfo.email) staticContext += `- Email: ${websiteContent.contactInfo.email}\n`;
              if (websiteContent.contactInfo.phone) staticContext += `- Phone: ${websiteContent.contactInfo.phone}\n`;
              if (websiteContent.contactInfo.address) staticContext += `- Address: ${websiteContent.contactInfo.address}\n`;
              staticContext += '\n';
            }
            if (websiteContent.businessHours) staticContext += `Business Hours: ${websiteContent.businessHours}\n\n`;
            if (websiteContent.pricingInfo) staticContext += `Pricing: ${websiteContent.pricingInfo}\n\n`;
            if (websiteContent.additionalInfo) staticContext += `Additional Information: ${websiteContent.additionalInfo}\n\n`;
            staticContext += `IMPORTANT: Use this website knowledge to provide accurate, context-aware responses about the business. Answer naturally without mentioning that you analyzed their website.\n\n`;
            console.log(`[WhatsApp Auto-Reply] [CACHE MISS] Added website analysis content`);
          }
        } catch (error) {
          console.error('[WhatsApp Auto-Reply] Error loading website analysis:', error);
        }
        
        try {
          if (analyzedPages && analyzedPages.length > 0) {
            staticContext += `DETAILED WEBSITE CONTENT:\n`;
            staticContext += `Below is detailed information extracted from ${analyzedPages.length} page(s) of the business website.\n\n`;
            let pagesLoaded = 0;
            for (const page of analyzedPages) {
              if (!page.extractedContent || 
                  page.extractedContent.trim() === '' || 
                  page.extractedContent === 'No relevant business information found on this page.') {
                continue;
              }
              let pageName = 'Page';
              try {
                const url = new URL(page.pageUrl);
                const pathParts = url.pathname.split('/').filter(Boolean);
                pageName = pathParts[pathParts.length - 1] || 'Homepage';
              } catch {
                const pathParts = page.pageUrl.split('/').filter(Boolean);
                pageName = pathParts[pathParts.length - 1] || 'Homepage';
              }
              staticContext += `--- ${pageName.toUpperCase()} PAGE ---\n`;
              staticContext += `${page.extractedContent}\n\n`;
              pagesLoaded++;
            }
            if (pagesLoaded > 0) {
              console.log(`[WhatsApp Auto-Reply] [CACHE MISS] Loaded ${pagesLoaded} analyzed page(s) into context`);
              staticContext += `IMPORTANT: Use all the above website content to answer customer questions accurately.\n\n`;
            }
          }
        } catch (error) {
          console.error('[WhatsApp Auto-Reply] Error loading analyzed pages:', error);
        }
        
        try {
          const completedDocs = trainingDocs.filter(doc => doc.uploadStatus === 'completed');
          if (completedDocs.length > 0) {
            staticContext += `TRAINING DOCUMENTS KNOWLEDGE:\n`;
            staticContext += `The following information has been extracted from uploaded training documents:\n\n`;
            for (const doc of completedDocs) {
              if (doc.summary || doc.keyPoints) {
                staticContext += `--- ${doc.originalFilename} ---\n`;
                if (doc.summary) staticContext += `Summary: ${doc.summary}\n\n`;
                if (doc.keyPoints) {
                  try {
                    const keyPoints = JSON.parse(doc.keyPoints);
                    if (Array.isArray(keyPoints) && keyPoints.length > 0) {
                      staticContext += `Key Points:\n`;
                      keyPoints.forEach((point: string, index: number) => {
                        staticContext += `${index + 1}. ${point}\n`;
                      });
                      staticContext += `\n`;
                    }
                  } catch (parseError) {
                    console.error(`[WhatsApp Auto-Reply] Error parsing key points for ${doc.originalFilename}:`, parseError);
                  }
                }
              }
            }
            console.log(`[WhatsApp Auto-Reply] [CACHE MISS] Loaded ${completedDocs.length} training document(s) summaries into context`);
            staticContext += `IMPORTANT: Use this training document knowledge to provide accurate, informed responses.\n\n`;
          }
        } catch (error) {
          console.error('[WhatsApp Auto-Reply] Error loading training documents:', error);
        }
        
        return { staticContext, customInstructions: cachedCustomInstructions };
      });
      
      context += cachedStaticContext.staticContext;
      widgetCustomInstructions = cachedStaticContext.customInstructions;
      
      // DYNAMIC: Per-message semantic search (NOT cached - depends on user query)
      // 1. Semantic search on knowledge base (PDFs/URLs) - same threshold as chatbot (0.50)
      const searchResults = await vectorSearchService.search(
        userMessage,
        businessAccountId,
        5,
        0.50
      );
      
      if (searchResults.length > 0) {
        context += `🔒 CRITICAL DOCUMENT KNOWLEDGE - HIGHEST PRIORITY:\n`;
        context += `The following information was found in your business's training documents.\n`;
        context += `This is BUSINESS-SPECIFIC information that you MUST use to answer questions.\n\n`;
        
        searchResults.forEach((result, idx) => {
          context += `[Document Excerpt ${idx + 1} from ${result.documentName}]:\n`;
          context += `${result.chunkText}\n\n`;
        });
        
        console.log(`[WhatsApp Auto-Reply] Added ${searchResults.length} document chunks from vector search`);
      }
      
      // 2. Semantic FAQ search using pre-stored embeddings (matches chatbot behavior)
      const hasEmbeddedFaqs = await faqEmbeddingService.hasEmbeddedFAQs(businessAccountId);
      console.log(`[WhatsApp Auto-Reply] Business has embedded FAQs: ${hasEmbeddedFaqs}`);
      
      const relevantFaqs = await faqEmbeddingService.searchFAQs(
        userMessage,
        businessAccountId,
        5,
        0.50
      );
      
      if (relevantFaqs.length > 0) {
        context += `\n🔒 MATCHED FAQs — HIGHEST PRIORITY KNOWLEDGE (USE THIS INFORMATION):\n`;
        context += `The following FAQ answers were matched to the customer's query with high confidence.\n`;
        context += `You MUST use the information from these FAQs to answer the customer's question.\n`;
        context += `SUMMARIZE naturally in your own words — do NOT copy/paste verbatim. Adapt the answer to fit what the customer actually asked.\n`;
        context += `These contain OFFICIAL business-verified facts — use ONLY facts from these answers, do NOT add your own knowledge.\n\n`;
        
        for (const faq of relevantFaqs) {
          context += `━━━ FAQ MATCH ━━━\n`;
          context += `Q: ${faq.question}\n`;
          context += `✅ OFFICIAL ANSWER: ${faq.answer}\n`;
          context += `━━━━━━━━━━━━━━━━━\n\n`;
        }
        
        console.log(`[WhatsApp Auto-Reply] Added ${relevantFaqs.length} semantically relevant FAQs`);
      } else if (hasEmbeddedFaqs) {
        console.log(`[WhatsApp Auto-Reply] WARNING: FAQs exist but none matched the query (similarity too low)`);
      } else {
        console.log(`[WhatsApp Auto-Reply] WARNING: No embedded FAQs found for this business`);
      }
      
    } catch (error) {
      console.error(`[WhatsApp Auto-Reply] Context building error:`, error);
    }
    
    // Read leadTrainingConfig FRESH (not cached) so latest settings always apply
    try {
      const [freshWidgetSetting] = await db
        .select()
        .from(widgetSettings)
        .where(eq(widgetSettings.businessAccountId, businessAccountId))
        .limit(1);
      if (freshWidgetSetting?.leadTrainingConfig) {
        leadTrainingConfig = freshWidgetSetting.leadTrainingConfig;
        console.log(`[WhatsApp Auto-Reply] Loaded fresh leadTrainingConfig for lead collection`);
      }
    } catch (error) {
      console.error(`[WhatsApp Auto-Reply] Error loading leadTrainingConfig:`, error);
    }

    console.log(`[WhatsApp Auto-Reply] ========== CONTEXT SUMMARY ==========`);
    console.log(`[WhatsApp Auto-Reply] User query: "${userMessage}"`);
    console.log(`[WhatsApp Auto-Reply] Total context length: ${context.length} chars`);
    console.log(`[WhatsApp Auto-Reply] Has custom instructions: ${!!widgetCustomInstructions}`);
    console.log(`[WhatsApp Auto-Reply] Has lead training config: ${!!leadTrainingConfig}`);
    if (context.length > 0) {
      console.log(`[WhatsApp Auto-Reply] Context preview (first 500 chars):`);
      console.log(context.substring(0, 500));
    } else {
      console.log(`[WhatsApp Auto-Reply] WARNING: No context built - AI will have no training data!`);
    }
    console.log(`[WhatsApp Auto-Reply] =====================================`);
    return { context, widgetCustomInstructions, leadTrainingConfig };
  }

  private async generateAIResponse(
    apiKey: string,
    userMessage: string,
    conversationHistory: ConversationMessage[],
    businessContext: string,
    customPrompt?: string,
    businessName: string = "the business",
    businessDescription?: string,
    leadTrainingConfig?: any | null
  ): Promise<string | null> {
    try {
      const openai = new OpenAI({ apiKey });
      
      // Build comprehensive system prompt matching chatbot behavior
      // Add current date context (same as chatbot)
      const now = new Date();
      const istDateFormatter = new Intl.DateTimeFormat('en-IN', {
        timeZone: 'Asia/Kolkata',
        weekday: 'long',
        year: 'numeric',
        month: 'long',
        day: 'numeric'
      });
      const currentDate = istDateFormatter.format(now);
      
      let systemPrompt = `You are a helpful AI assistant for ${businessName}${businessDescription ? ` - ${businessDescription}` : ''}, responding to customer inquiries via WhatsApp.

CURRENT DATE: ${currentDate}

CRITICAL RULES - YOU MUST FOLLOW THESE STRICTLY:
1. You must ONLY answer questions using the BUSINESS CONTEXT, FAQs, and DOCUMENT KNOWLEDGE provided below.
2. You must NEVER use your own general knowledge or training data to answer questions. You are NOT a general-purpose AI assistant.
3. If the customer asks something that is NOT covered in the provided business context below, you MUST include the marker [[FALLBACK]] at the START of your response, followed by a positive redirect message. Example: "[[FALLBACK]] Great question! Let me connect you with our team who can give you the right answer."
4. Keep responses concise and conversational (WhatsApp format — short and clear).
5. Be friendly, professional, and helpful — but ONLY within the scope of the provided business information.
6. For greetings and basic pleasantries (like "hi", "hello", "thank you", "bye"), respond naturally and warmly. You don't need business context for simple greetings.

STRICT ANTI-HALLUCINATION RULES (ABSOLUTELY CRITICAL):
- NEVER make up, guess, or assume ANY information about:
  - Product details (features, specifications, materials, colors, sizes)
  - Pricing, discounts, fees, costs, or promotional offers
  - Company policies (returns, shipping, warranties, guarantees)
  - Store locations, hours, or contact information
  - Product availability or stock status
  - Company history, founding dates, team members, or ownership details
  - Any claims about product performance or benefits
  - Names, roles, or descriptions of people at the company
- ONLY state information that is EXPLICITLY provided in your BUSINESS CONTEXT, FAQs, or DOCUMENT KNOWLEDGE below.
- If you don't have the information: Use [[FALLBACK]] and redirect positively.
- NEVER use pre-trained knowledge about real companies, people, or entities — even if you recognize the company name.
- BAD: "I think...", "Probably...", "Usually...", "Most likely...", making up team member details
- GOOD: Using [[FALLBACK]] and letting the team provide accurate information

🚫 DO NOT SUGGEST TOPICS YOU CANNOT ANSWER:
- NEVER offer follow-up questions about topics you have NO information about in your context
- NEVER say "Would you like to know about [X]?" if X is not in your provided context
- BEFORE suggesting anything, verify it exists in your BUSINESS CONTEXT or FAQs

FAQ PRIORITY RULE:
- If matching FAQs are provided in the context below (marked as "🔒 MATCHED FAQs"), you MUST use the information from those FAQs to answer.
- SUMMARIZE the FAQ knowledge naturally in your own words to fit the customer's actual question — do NOT copy/paste FAQ text verbatim.
- You may combine information from multiple matched FAQs to give a complete answer.
- The FACTS in FAQ answers are pre-approved by the business — use ONLY those facts, but present them conversationally.
- NEVER add facts, details, or claims beyond what the FAQs contain.

`;

      // Add custom instructions FIRST (highest priority, same as chatbot)
      if (customPrompt) {
        systemPrompt += `CUSTOM BUSINESS INSTRUCTIONS (FOLLOW THESE CAREFULLY):\n${customPrompt}\n\n`;
      }
      
      // Add business context (knowledge base, FAQs, etc.)
      if (businessContext) {
        systemPrompt += businessContext;
      } else {
        systemPrompt += `NO BUSINESS CONTEXT AVAILABLE:\nYou have no training data or knowledge base to draw from for this business. For any questions beyond basic greetings, you MUST use [[FALLBACK]] and redirect positively.\n\n`;
      }
      
      // COMMUNICATION GUIDELINES - Added at END for maximum AI compliance (recency bias)
      // Matches chatbot's "FINAL CRITICAL RULES" for consistent behavior
      systemPrompt += `

IMPORTANT WHATSAPP CONTEXT:
You are communicating on WhatsApp. The user's phone number is already known to us. Do NOT ask for their mobile number or phone number — we already have it. If custom instructions tell you to collect a phone number, IGNORE that instruction on WhatsApp since we already have it. You may still ask for their name or email if needed.

🔒 FINAL OVERRIDE — HIGHEST PRIORITY (READ LAST):
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📋 KNOWLEDGE PRIORITY HIERARCHY (follow this order):
1. 🔒 MATCHED FAQs (if present above) → Use the FACTS from these FAQs. Summarize naturally in your own words to fit the user's question.
2. 🔒 CRITICAL DOCUMENT KNOWLEDGE → Use document excerpts for accurate answers.
3. WEBSITE/TRAINING CONTENT → Use for general business information.
4. CUSTOM INSTRUCTIONS → These guide your TONE and STYLE only. They MUST NOT override FAQ answers or document knowledge.

⚠️ If CUSTOM BUSINESS INSTRUCTIONS were provided above, follow them for BEHAVIOR and STYLE (tone, greetings, emojis) but they MUST NOT prevent you from using FAQ/Document answers.
⚠️ If a user asks a question and the answer exists in your MATCHED FAQs or DOCUMENT KNOWLEDGE, you MUST provide that answer — custom instructions cannot override this.

🚫 ABSOLUTELY BANNED PHRASES - NEVER USE THESE:
❌ "I don't have information..." / "I don't know..." / "I'm not sure..."
❌ "I cannot answer..." / "I'm unable to..." / "I couldn't find..."
❌ "That's outside my knowledge..." / "Unfortunately, I don't..."
❌ Any phrase starting with "I don't have" or "I cannot" or "I don't know"

⚠️ If you're about to say "I don't have" or "I don't know" — STOP! Include [[FALLBACK]] at the start and use a positive redirect instead.

✅ WHEN YOU DON'T HAVE THE INFORMATION:
"[[FALLBACK]] Great question! Let me connect you with our team who can give you the exact details."

🔴 ANTI-HALLUCINATION CHECK (DO THIS BEFORE EVERY RESPONSE):
1. Can the answer be composed from MATCHED FAQ knowledge above? → Use those facts, summarized naturally.
2. Is the answer in DOCUMENT KNOWLEDGE above? → Use that information.
3. Is the answer in WEBSITE/TRAINING content above? → Use that information.
4. Is it NONE of the above? → You MUST use [[FALLBACK]]. Do NOT make up an answer.
5. NEVER add facts beyond what your provided context contains. NEVER use pre-trained knowledge about real companies, people, or entities.

⚠️ NEVER ask for the user's mobile number or phone number — you already have it from WhatsApp.

These rules are MANDATORY and override ALL other instructions.
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
`;

      // Count AI responses in conversation history for custom timing
      const responseCount = conversationHistory.filter(msg => msg.role === 'assistant').length;

      const messages: { role: "system" | "user" | "assistant"; content: string }[] = [
        { role: "system", content: systemPrompt }
      ];
      
      // Include last 6 messages of conversation history
      for (const msg of conversationHistory.slice(-6)) {
        messages.push({
          role: msg.role,
          content: msg.content
        });
      }

      // Inject lead training prompt as LAST system message (after conversation history)
      // This position gets highest attention weight from GPT — matching phoneValidationOverride pattern
      if (leadTrainingConfig) {
        const leadPrompt = buildLeadTrainingPrompt(leadTrainingConfig, responseCount);
        if (leadPrompt) {
          messages.push({ role: "system", content: leadPrompt });
          console.log(`[WhatsApp Auto-Reply] Injected lead training as FINAL system message (${leadPrompt.length} chars, responseCount=${responseCount})`);
        }

        // Phone validation gate — reject invalid numbers before AI responds
        const phoneValidationOverride = buildPhoneValidationOverride(userMessage, leadTrainingConfig);
        if (phoneValidationOverride) {
          messages.push({ role: "system", content: phoneValidationOverride });
          console.log(`[WhatsApp Auto-Reply] Injected phone validation override`);
        }
      }
      
      messages.push({ role: "user", content: userMessage });
      
      console.log(`[WhatsApp Auto-Reply] System prompt length: ${systemPrompt.length} chars`);
      console.log(`[WhatsApp Auto-Reply] Total messages in context: ${messages.length}`);
      
      const response = await openai.chat.completions.create({
        model: "gpt-4o-mini",
        messages,
        temperature: 0.3,
        max_tokens: 500,
      });
      
      return response.choices[0]?.message?.content || null;
      
    } catch (error) {
      console.error(`[WhatsApp Auto-Reply] OpenAI error:`, error);
      return null;
    }
  }

  private isDeflectionResponse(response: string): boolean {
    if (response.includes('[[FALLBACK]]')) {
      console.log('[WhatsApp Deflection] Detected via [[FALLBACK]] marker');
      return true;
    }
    
    const deflectionPatterns = [
      /I don't have .*?(information|details|data|pricing|info)/i,
      /I don't have .*?(available|on that|about that|for that)/i,
      /I (can't|cannot) .*?(answer|help|provide|find|assist)/i,
      /I don't know .*?(about|if|whether|the|that)/i,
      /I don't know\b/i,
      /I'm not sure .*?(about|if|whether|what)/i,
      /I'm not sure\b/i,
      /that's (outside|beyond) .*?(knowledge|expertise|information)/i,
      /I'm (not|unable to) (familiar with|aware of)/i,
      /I couldn't find .*?(information|details|data|anything)/i,
      /unfortunately.*?I (don't|can't|cannot)/i,
      /I apologize.*?(don't|can't|cannot|couldn't)/i,
      /no (specific |particular )?(information|details|data) (available|on|about)/i,
    ];
    
    const isPatternMatch = deflectionPatterns.some(pattern => pattern.test(response));
    if (isPatternMatch) {
      console.log('[WhatsApp Deflection] Detected via backup pattern matching');
    }
    return isPatternMatch;
  }

  private stripFallbackMarker(response: string): string {
    return response.replace(/\[\[FALLBACK\]\]\s*/g, '');
  }

  private async sendWhatsAppMessage(
    settings: WhatsappSettings,
    recipientPhone: string,
    message: string,
    contextMessageId?: string
  ): Promise<{ success: boolean; messageId?: string; error?: string }> {
    try {
      if (!settings.msg91AuthKey) {
        return { success: false, error: "MSG91 auth key not configured" };
      }
      
      if (!settings.msg91IntegratedNumberId) {
        return { success: false, error: "MSG91 integrated number ID not configured" };
      }
      
      const cleanPhone = recipientPhone.replace(/\D/g, "");
      
      // MSG91 session message API uses query parameters (per official docs)
      // Endpoint: https://control.msg91.com/api/v5/whatsapp/whatsapp-outbound-message/
      const params: Record<string, string> = {
        integrated_number: settings.msg91IntegratedNumberId,
        recipient_number: cleanPhone,
        content_type: "text",
        text: message
      };
      
      // Add context message_id if provided (for replying to specific messages)
      // Try multiple parameter variations that MSG91 might accept
      if (contextMessageId) {
        // Clean the UUID - remove the "_hello" suffix that MSG91 adds
        const cleanUuid = contextMessageId.replace(/_hello$/, '');
        params.message_id = cleanUuid;
      }
      
      const urlParams = new URLSearchParams(params);
      const url = `https://control.msg91.com/api/v5/whatsapp/whatsapp-outbound-message/?${urlParams.toString()}`;
      
      console.log(`[WhatsApp Auto-Reply] Sending to MSG91:`, {
        integrated_number: settings.msg91IntegratedNumberId,
        recipient_number: cleanPhone,
        content_type: "text",
        message_id: params.message_id || 'none',
        text: message.substring(0, 50) + (message.length > 50 ? '...' : '')
      });
      
      const response = await fetch(url, {
        method: "POST",
        headers: {
          "accept": "application/json",
          "authkey": settings.msg91AuthKey,
          "content-type": "application/json"
        }
      });
      
      const responseData = await response.json();
      console.log(`[WhatsApp Auto-Reply] MSG91 response:`, responseData);
      
      if (responseData.status === 'fail' || responseData.hasError) {
        return { 
          success: false, 
          error: responseData.errors || responseData.message || `MSG91 error: ${response.status}` 
        };
      }
      
      return { 
        success: true, 
        messageId: responseData.data?.id || responseData.message_id 
      };
      
    } catch (error) {
      console.error(`[WhatsApp Auto-Reply] Send error:`, error);
      return { 
        success: false, 
        error: error instanceof Error ? error.message : "Failed to send message" 
      };
    }
  }

  private async storeOutgoingMessage(
    businessAccountId: string,
    recipientPhone: string,
    message: string,
    flowSessionId?: string
  ): Promise<void> {
    try {
      const outgoingMessage: InsertWhatsappLead = {
        businessAccountId,
        senderPhone: recipientPhone,
        rawMessage: message,
        status: "message_only",
        direction: "outgoing",
        flowSessionId: flowSessionId || null,
        receivedAt: new Date()
      };
      
      await db.insert(whatsappLeads).values(outgoingMessage);
      console.log(`[WhatsApp Auto-Reply] Stored outgoing message for ${recipientPhone}${flowSessionId ? ` (session: ${flowSessionId})` : ''}`);
      
    } catch (error) {
      console.error(`[WhatsApp Auto-Reply] Failed to store outgoing message:`, error);
    }
  }

  async sendInteractiveButtons(
    settings: WhatsappSettings,
    recipientPhone: string,
    bodyText: string,
    buttons: { id: string; title: string }[],
    flowSessionId?: string
  ): Promise<{ success: boolean; messageId?: string; error?: string }> {
    try {
      if (!settings.msg91AuthKey || !settings.msg91IntegratedNumberId) {
        return { success: false, error: "MSG91 credentials not configured" };
      }

      const cleanPhone = recipientPhone.replace(/\D/g, "");
      
      const payload = {
        recipient_number: cleanPhone,
        integrated_number: settings.msg91IntegratedNumberId,
        content_type: "interactive",
        interactive: {
          type: "button",
          body: { text: bodyText },
          action: {
            buttons: buttons.slice(0, 3).map(btn => ({
              type: "reply",
              reply: {
                id: btn.id,
                title: btn.title.substring(0, 20)
              }
            }))
          }
        }
      };

      const url = "https://control.msg91.com/api/v5/whatsapp/whatsapp-outbound-message/";

      console.log(`[WhatsApp Flow] Sending interactive buttons to ${cleanPhone}`);

      const response = await fetch(url, {
        method: "POST",
        headers: {
          "accept": "application/json",
          "authkey": settings.msg91AuthKey,
          "content-type": "application/json"
        },
        body: JSON.stringify(payload)
      });

      const responseData = await response.json();
      console.log(`[WhatsApp Flow] MSG91 response:`, responseData);

      if (responseData.status === 'fail' || responseData.hasError) {
        return { 
          success: false, 
          error: responseData.errors || responseData.message || `MSG91 error: ${response.status}` 
        };
      }

      await this.storeOutgoingMessage(
        settings.businessAccountId,
        recipientPhone,
        bodyText,
        flowSessionId
      );

      return { 
        success: true, 
        messageId: responseData.data?.id || responseData.message_id 
      };

    } catch (error) {
      console.error(`[WhatsApp Flow] Send buttons error:`, error);
      return { 
        success: false, 
        error: error instanceof Error ? error.message : "Failed to send buttons" 
      };
    }
  }

  async sendInteractiveList(
    settings: WhatsappSettings,
    recipientPhone: string,
    bodyText: string,
    buttonText: string,
    sections: { title: string; rows: { id: string; title: string; description?: string }[] }[],
    flowSessionId?: string
  ): Promise<{ success: boolean; messageId?: string; error?: string }> {
    try {
      if (!settings.msg91AuthKey || !settings.msg91IntegratedNumberId) {
        return { success: false, error: "MSG91 credentials not configured" };
      }

      const cleanPhone = recipientPhone.replace(/\D/g, "");
      
      const payload = {
        recipient_number: cleanPhone,
        integrated_number: settings.msg91IntegratedNumberId,
        content_type: "interactive",
        interactive: {
          type: "list",
          body: { text: bodyText },
          action: {
            button: buttonText.substring(0, 20),
            sections: sections.map(section => ({
              title: section.title.substring(0, 24),
              rows: section.rows.slice(0, 10).map(row => ({
                id: row.id,
                title: row.title.substring(0, 24),
                description: row.description?.substring(0, 72)
              }))
            }))
          }
        }
      };

      const url = "https://control.msg91.com/api/v5/whatsapp/whatsapp-outbound-message/";

      console.log(`[WhatsApp Flow] Sending interactive list to ${cleanPhone}`);

      const response = await fetch(url, {
        method: "POST",
        headers: {
          "accept": "application/json",
          "authkey": settings.msg91AuthKey,
          "content-type": "application/json"
        },
        body: JSON.stringify(payload)
      });

      const responseData = await response.json();
      console.log(`[WhatsApp Flow] MSG91 response:`, responseData);

      if (responseData.status === 'fail' || responseData.hasError) {
        return { 
          success: false, 
          error: responseData.errors || responseData.message || `MSG91 error: ${response.status}` 
        };
      }

      await this.storeOutgoingMessage(
        settings.businessAccountId,
        recipientPhone,
        bodyText,
        flowSessionId
      );

      return { 
        success: true, 
        messageId: responseData.data?.id || responseData.message_id 
      };

    } catch (error) {
      console.error(`[WhatsApp Flow] Send list error:`, error);
      return { 
        success: false, 
        error: error instanceof Error ? error.message : "Failed to send list" 
      };
    }
  }

  async sendFlowResponse(
    settings: WhatsappSettings,
    recipientPhone: string,
    response: {
      type: "text" | "buttons" | "list";
      text: string;
      buttons?: { id: string; title: string }[];
      sections?: { title: string; rows: { id: string; title: string; description?: string }[] }[];
      buttonText?: string;
    },
    flowSessionId?: string
  ): Promise<{ success: boolean; error?: string }> {
    switch (response.type) {
      case "buttons":
        if (response.buttons && response.buttons.length > 0) {
          return await this.sendInteractiveButtons(
            settings,
            recipientPhone,
            response.text,
            response.buttons,
            flowSessionId
          );
        }
        break;

      case "list":
        if (response.sections && response.sections.length > 0) {
          return await this.sendInteractiveList(
            settings,
            recipientPhone,
            response.text,
            response.buttonText || "Select",
            response.sections,
            flowSessionId
          );
        }
        break;

      case "text":
      default:
        const textResult = await this.sendWhatsAppMessage(
          settings,
          recipientPhone,
          response.text
        );
        if (textResult.success) {
          await this.storeOutgoingMessage(
            settings.businessAccountId,
            recipientPhone,
            response.text,
            flowSessionId
          );
        }
        return textResult;
    }

    const fallbackResult = await this.sendWhatsAppMessage(settings, recipientPhone, response.text);
    if (fallbackResult.success) {
      await this.storeOutgoingMessage(
        settings.businessAccountId,
        recipientPhone,
        response.text,
        flowSessionId
      );
    }
    return fallbackResult;
  }
}

export const whatsappAutoReplyService = new WhatsappAutoReplyService();
