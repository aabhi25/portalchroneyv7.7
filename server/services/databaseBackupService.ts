import { spawn } from "child_process";
import { createGzip, createGunzip, gzip } from "zlib";
import { promisify } from "util";
import { PassThrough, Transform, Readable } from "stream";
import { pipeline } from "stream/promises";
import * as readline from "readline";
import { r2Storage } from "./r2StorageService";
import { backupJobManager, BackupJobStatus } from "./backupJobManager";
import { storage } from "../storage";

const gzipAsync = promisify(gzip);

interface RestoreResult {
  success: boolean;
  error?: string;
  duration?: number;
}

interface BackupResult {
  success: boolean;
  filename?: string;
  size?: number;
  type?: "daily" | "weekly" | "monthly";
  error?: string;
  duration?: number;
}

interface BackupFile {
  key: string;
  size: number;
  lastModified: Date;
  type: "daily" | "weekly" | "monthly";
}

export interface VerificationResult {
  tableName: string;
  expected: number;
  actual: number;
  status: 'ok' | 'mismatch' | 'recovered' | 'failed';
}

export interface RestoreProgress {
  active: boolean;
  stage: string;
  stageNumber: number;
  totalStages: number;
  percent: number;
  detail: string;
  startedAt: number;
  error?: string;
  verificationReport?: VerificationResult[];
}

const BACKUP_PREFIX = "database-backups";
const RETENTION_DAYS = {
  daily: 3,
  weekly: 28,
  monthly: 90,
};

const PG_DUMP_TIMEOUT_MS = 30 * 60 * 1000; // 30 minutes for large databases
const STREAMING_BACKUP_TIMEOUT_MS = 60 * 60 * 1000; // 1 hour for streaming backup

class DatabaseBackupService {
  private activePgDump: ReturnType<typeof spawn> | null = null;
  private activeAbortSignal: { aborted: boolean } | null = null;
  private restoreProgress: RestoreProgress | null = null;

  getRestoreProgress(): RestoreProgress | null {
    return this.restoreProgress;
  }

  private setRestoreProgress(stage: string, stageNumber: number, totalStages: number, percent: number, detail: string) {
    this.restoreProgress = {
      active: true,
      stage,
      stageNumber,
      totalStages,
      percent,
      detail,
      startedAt: this.restoreProgress?.startedAt || Date.now(),
    };
  }

  private clearRestoreProgress(error?: string, verificationReport?: VerificationResult[]) {
    if (error) {
      this.restoreProgress = {
        active: false,
        stage: 'failed',
        stageNumber: 0,
        totalStages: 0,
        percent: 0,
        detail: error,
        startedAt: this.restoreProgress?.startedAt || Date.now(),
        error,
      };
      setTimeout(() => { this.restoreProgress = null; }, 30000);
    } else {
      const okCount = verificationReport?.filter(r => r.status === 'ok').length ?? 0;
      const recoveredCount = verificationReport?.filter(r => r.status === 'recovered').length ?? 0;
      const failedCount = verificationReport?.filter(r => r.status === 'failed').length ?? 0;
      const detail = verificationReport
        ? `Verified ${okCount} tables OK, ${recoveredCount} auto-recovered${failedCount > 0 ? `, ${failedCount} failed` : ''}.`
        : 'Restore completed successfully';
      this.restoreProgress = {
        active: false,
        stage: 'completed',
        stageNumber: 0,
        totalStages: 0,
        percent: 100,
        detail,
        startedAt: this.restoreProgress?.startedAt || Date.now(),
        verificationReport,
      };
      setTimeout(() => { this.restoreProgress = null; }, 30000);
    }
  }

  cancelActiveBackup(): boolean {
    const activeJob = backupJobManager.getActiveJob();
    if (!activeJob) {
      return false;
    }

    this.log('CANCEL', 'Cancelling active backup...');

    if (this.activeAbortSignal) {
      this.activeAbortSignal.aborted = true;
      this.activeAbortSignal = null;
    }

    if (this.activePgDump && !this.activePgDump.killed) {
      this.activePgDump.kill('SIGTERM');
      this.activePgDump = null;
    }

    backupJobManager.completeJob(activeJob.id, {
      success: false,
      error: 'Backup cancelled by user',
    });

    this.log('CANCEL', 'Backup cancelled successfully');
    return true;
  }

  private getBackupType(date: Date): "daily" | "weekly" | "monthly" {
    const dayOfMonth = date.getDate();
    const dayOfWeek = date.getDay();

    if (dayOfMonth === 1) {
      return "monthly";
    }
    if (dayOfWeek === 0) {
      return "weekly";
    }
    return "daily";
  }

  private formatDate(date: Date): string {
    return date.toISOString().split("T")[0];
  }

  private getBackupFilename(type: "daily" | "weekly" | "monthly", date: Date): string {
    const dateStr = this.formatDate(date);
    return `${BACKUP_PREFIX}/${type}/backup_${dateStr}.sql.gz`;
  }

  private log(stage: string, message: string, data?: any): void {
    const timestamp = new Date().toISOString();
    const logMessage = `[Database Backup] [${stage}] ${message}`;
    if (data) {
      console.log(logMessage, data);
    } else {
      console.log(logMessage);
    }
  }

  private logError(stage: string, message: string, error?: any): void {
    const timestamp = new Date().toISOString();
    console.error(`[Database Backup] [${stage}] ERROR: ${message}`, error || '');
  }

  private async createStreamingBackup(
    databaseUrl: string,
    filename: string,
    onProgress?: (stage: string, message: string, progress: number) => void
  ): Promise<{ success: boolean; totalBytes: number; duration: number; error?: string }> {
    const startTime = Date.now();
    
    return new Promise((resolve) => {
      let resolved = false;
      let timeoutId: NodeJS.Timeout | null = null;
      let pgDumpTimeoutId: NodeJS.Timeout | null = null;
      
      const safeResolve = (result: { success: boolean; totalBytes: number; duration: number; error?: string }) => {
        if (resolved) return;
        resolved = true;
        if (timeoutId) clearTimeout(timeoutId);
        if (pgDumpTimeoutId) clearTimeout(pgDumpTimeoutId);
        resolve(result);
      };
      
      // Abort signal for cancelling the multipart upload
      const abortSignal = { aborted: false };
      this.activeAbortSignal = abortSignal;
      
      const cleanup = (pgDump: ReturnType<typeof spawn>, gzipStream: ReturnType<typeof createGzip>, progressStream: PassThrough) => {
        try {
          abortSignal.aborted = true;
          if (!pgDump.killed) pgDump.kill('SIGTERM');
          progressStream.destroy();
          gzipStream.destroy();
          this.activePgDump = null;
          this.activeAbortSignal = null;
        } catch (e) {
          this.logError('STREAM', 'Cleanup error', e);
        }
      };

      this.log('STREAM', 'Starting streaming backup (pg_dump -> gzip -> R2 multipart upload)...');
      onProgress?.('dumping', 'Starting streaming database dump...', 15);

      const pgDump = spawn('pg_dump', [databaseUrl, '--no-owner', '--no-acl'], {
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      this.activePgDump = pgDump;

      const errorChunks: string[] = [];
      let pgDumpExited = false;
      let pgDumpExitCode: number | null = null;
      let uploadStarted = false;
      
      // Create a promise that resolves when pg_dump completes
      let pgDumpResolve: (code: number) => void;
      const pgDumpComplete = new Promise<number>((res) => {
        pgDumpResolve = res;
      });

      // Create gzip compression stream with low memory settings
      const gzipStream = createGzip({ level: 1, memLevel: 8 });
      
      // Track progress
      let bytesProcessed = 0;
      const progressStream = new PassThrough();

      // Set pg_dump timeout (30 minutes)
      pgDumpTimeoutId = setTimeout(() => {
        if (!pgDumpExited) {
          this.logError('STREAM', `pg_dump timed out after ${PG_DUMP_TIMEOUT_MS / 1000 / 60} minutes`);
          cleanup(pgDump, gzipStream, progressStream);
          safeResolve({
            success: false,
            totalBytes: 0,
            duration: Date.now() - startTime,
            error: `pg_dump timed out after ${PG_DUMP_TIMEOUT_MS / 1000 / 60} minutes`
          });
        }
      }, PG_DUMP_TIMEOUT_MS);

      pgDump.stderr.on('data', (chunk: Buffer) => {
        errorChunks.push(chunk.toString());
      });

      pgDump.on('error', (error) => {
        this.logError('STREAM', 'pg_dump process error', error);
        cleanup(pgDump, gzipStream, progressStream);
        safeResolve({
          success: false,
          totalBytes: 0,
          duration: Date.now() - startTime,
          error: `pg_dump process error: ${error.message}`
        });
      });

      pgDump.on('close', (code) => {
        pgDumpExited = true;
        pgDumpExitCode = code;
        pgDumpResolve(code ?? -1); // Resolve the promise with exit code
        if (pgDumpTimeoutId) clearTimeout(pgDumpTimeoutId);
        
        if (code !== 0) {
          const errorMsg = errorChunks.join('') || `pg_dump exited with code ${code}`;
          this.logError('STREAM', `pg_dump failed with exit code ${code}`, errorMsg);
          
          // Always abort immediately on pg_dump failure - cleanup will set abortSignal
          // which stops the multipart upload and triggers AbortMultipartUploadCommand
          cleanup(pgDump, gzipStream, progressStream);
          safeResolve({
            success: false,
            totalBytes: 0,
            duration: Date.now() - startTime,
            error: `pg_dump failed: ${errorMsg}`
          });
        } else {
          this.log('STREAM', 'pg_dump completed successfully, waiting for upload to finish...');
        }
      });

      // Pipe pg_dump output through gzip
      pgDump.stdout.pipe(gzipStream);

      progressStream.on('data', (chunk) => {
        bytesProcessed += chunk.length;
        if (bytesProcessed % (10 * 1024 * 1024) < 65536) {
          const mbProcessed = (bytesProcessed / 1024 / 1024).toFixed(1);
          this.log('STREAM', `Streaming progress: ${mbProcessed} MB compressed`);
          onProgress?.('uploading', `Streaming: ${mbProcessed} MB uploaded...`, Math.min(80, 20 + (bytesProcessed / 1024 / 1024)));
        }
      });

      gzipStream.pipe(progressStream);

      // Upload the stream using multipart upload
      onProgress?.('uploading', 'Starting multipart upload to R2...', 20);
      uploadStarted = true;
      
      r2Storage.uploadStreamMultipart(
        progressStream,
        filename,
        'application/gzip',
        (bytesUploaded, partNumber) => {
          const mbUploaded = (bytesUploaded / 1024 / 1024).toFixed(1);
          onProgress?.('uploading', `Uploaded part ${partNumber} (${mbUploaded} MB total)...`, Math.min(95, 30 + partNumber * 5));
        },
        abortSignal // Pass abort signal to allow cancellation
      ).then(async (uploadResult) => {
        const duration = Date.now() - startTime;
        
        if (!uploadResult.success) {
          this.logError('STREAM', 'Multipart upload failed', uploadResult.error);
          safeResolve({
            success: false,
            totalBytes: 0,
            duration,
            error: uploadResult.error || 'Multipart upload failed'
          });
          return;
        }

        // Wait for pg_dump to complete - use the promise instead of polling
        // This ensures we don't declare success until pg_dump has definitively exited
        this.log('STREAM', 'Upload complete, waiting for pg_dump to confirm success...');
        const exitCode = await pgDumpComplete;

        // Check if pg_dump completed successfully
        if (exitCode !== 0) {
          const errorMsg = errorChunks.join('') || `pg_dump exited with code ${exitCode}`;
          this.logError('STREAM', 'pg_dump failed after upload completed, deleting uploaded backup');
          
          // Delete the corrupt/partial backup
          try {
            await r2Storage.deleteFile(filename);
            this.log('STREAM', 'Deleted partial backup file');
          } catch (deleteError) {
            this.logError('STREAM', 'Failed to delete partial backup', deleteError);
          }
          
          safeResolve({
            success: false,
            totalBytes: uploadResult.totalBytes || 0,
            duration: Date.now() - startTime, // Recalculate after waiting
            error: `pg_dump failed: ${errorMsg}`
          });
          return;
        }

        const finalDuration = Date.now() - startTime;
        this.log('STREAM', `Streaming backup completed successfully`, {
          totalBytes: uploadResult.totalBytes,
          totalMB: ((uploadResult.totalBytes || 0) / 1024 / 1024).toFixed(2),
          durationSec: (finalDuration / 1000).toFixed(1)
        });

        safeResolve({
          success: true,
          totalBytes: uploadResult.totalBytes || 0,
          duration: finalDuration
        });
      }).catch((error) => {
        const duration = Date.now() - startTime;
        this.logError('STREAM', 'Streaming backup failed', error);
        cleanup(pgDump, gzipStream, progressStream);
        safeResolve({
          success: false,
          totalBytes: 0,
          duration,
          error: error.message || 'Unknown streaming error'
        });
      });

      // Set overall timeout (1 hour)
      timeoutId = setTimeout(() => {
        this.logError('STREAM', `Overall backup timed out after ${STREAMING_BACKUP_TIMEOUT_MS / 1000 / 60} minutes`);
        cleanup(pgDump, gzipStream, progressStream);
        safeResolve({
          success: false,
          totalBytes: 0,
          duration: Date.now() - startTime,
          error: `Streaming backup timed out after ${STREAMING_BACKUP_TIMEOUT_MS / 1000 / 60} minutes`
        });
      }, STREAMING_BACKUP_TIMEOUT_MS);
    });
  }

  private async runPgDump(databaseUrl: string): Promise<{ data: Buffer; duration: number }> {
    return new Promise((resolve, reject) => {
      const startTime = Date.now();
      const chunks: Buffer[] = [];
      const errorChunks: string[] = [];

      this.log('PG_DUMP', 'Starting pg_dump process...');

      const pgDump = spawn('pg_dump', [databaseUrl, '--no-owner', '--no-acl'], {
        stdio: ['ignore', 'pipe', 'pipe'],
        timeout: PG_DUMP_TIMEOUT_MS,
      });

      const timeoutId = setTimeout(() => {
        this.logError('PG_DUMP', `Timeout after ${PG_DUMP_TIMEOUT_MS / 1000} seconds`);
        pgDump.kill('SIGTERM');
        reject(new Error(`pg_dump timed out after ${PG_DUMP_TIMEOUT_MS / 1000} seconds`));
      }, PG_DUMP_TIMEOUT_MS);

      pgDump.stdout.on('data', (chunk: Buffer) => {
        chunks.push(chunk);
      });

      pgDump.stderr.on('data', (chunk: Buffer) => {
        errorChunks.push(chunk.toString());
      });

      pgDump.on('close', (code) => {
        clearTimeout(timeoutId);
        const duration = Date.now() - startTime;

        if (code === 0) {
          const data = Buffer.concat(chunks);
          this.log('PG_DUMP', `Completed successfully in ${(duration / 1000).toFixed(1)}s`, {
            sizeBytes: data.length,
            sizeMB: (data.length / 1024 / 1024).toFixed(2)
          });
          resolve({ data, duration });
        } else {
          const errorMsg = errorChunks.join('') || `pg_dump exited with code ${code}`;
          this.logError('PG_DUMP', `Failed with exit code ${code}`, errorMsg);
          reject(new Error(`pg_dump failed: ${errorMsg}`));
        }
      });

      pgDump.on('error', (error) => {
        clearTimeout(timeoutId);
        this.logError('PG_DUMP', 'Process error', error);
        reject(new Error(`pg_dump process error: ${error.message}`));
      });
    });
  }

  private async compressData(data: Buffer): Promise<{ compressed: Buffer; duration: number }> {
    const startTime = Date.now();
    this.log('COMPRESS', `Compressing ${(data.length / 1024 / 1024).toFixed(2)} MB of data...`);

    const compressed = await gzipAsync(data, { level: 1 });
    const duration = Date.now() - startTime;
    const ratio = ((1 - compressed.length / data.length) * 100).toFixed(1);

    this.log('COMPRESS', `Completed in ${(duration / 1000).toFixed(1)}s`, {
      originalMB: (data.length / 1024 / 1024).toFixed(2),
      compressedMB: (compressed.length / 1024 / 1024).toFixed(2),
      compressionRatio: `${ratio}%`
    });

    return { compressed, duration };
  }

  private async uploadToR2(data: Buffer, filename: string): Promise<{ duration: number }> {
    const startTime = Date.now();
    this.log('UPLOAD', `Uploading ${(data.length / 1024 / 1024).toFixed(2)} MB to R2...`, { filename });

    const uploadResult = await r2Storage.uploadWithExactKey(
      data,
      filename,
      "application/gzip"
    );

    const duration = Date.now() - startTime;

    if (!uploadResult.success) {
      this.logError('UPLOAD', 'Failed to upload to R2', uploadResult.error);
      throw new Error(`R2 upload failed: ${uploadResult.error}`);
    }

    this.log('UPLOAD', `Completed in ${(duration / 1000).toFixed(1)}s`, {
      url: uploadResult.url
    });

    return { duration };
  }

  async createBackup(jobId?: string, triggeredBy: string = 'system'): Promise<BackupResult> {
    const overallStartTime = Date.now();
    const now = new Date();
    const backupType = this.getBackupType(now);
    const filename = this.getBackupFilename(backupType, now);
    const correlationId = jobId || `backup_${Date.now()}_${Math.random().toString(36).substring(2, 8)}`;

    const updateProgress = (status: BackupJobStatus, message: string, progress: number) => {
      if (jobId) {
        backupJobManager.setStatus(jobId, status, message, progress);
      }
    };

    this.log('START', `Beginning ${backupType} backup`, { filename, correlationId });
    updateProgress('pending', 'Initializing backup...', 5);

    // Create persistent backup job record
    try {
      await storage.createBackupJob({
        correlationId,
        operation: 'create',
        status: 'running',
        backupType,
        backupKey: filename,
        triggeredBy,
      });
    } catch (dbError) {
      this.logError('DB_LOG', 'Failed to create backup job record', dbError);
    }

    try {
      const databaseUrl = process.env.DATABASE_URL;
      if (!databaseUrl) {
        const errorMsg = "Database connection not configured";
        this.logError('CONFIG', 'DATABASE_URL environment variable not set');
        const result = { success: false, error: errorMsg };
        if (jobId) backupJobManager.completeJob(jobId, result);
        await this.updateBackupJobFailed(correlationId, errorMsg, 'DATABASE_URL environment variable not set');
        return result;
      }

      this.log('CONFIG', 'Database URL found, checking R2 storage...');
      updateProgress('pending', 'Checking R2 storage configuration...', 10);
      
      const r2Configured = await r2Storage.ensureInitialized();
      if (!r2Configured) {
        const errorMsg = "Cloud storage not configured. Please configure R2 settings first.";
        this.logError('CONFIG', 'R2 storage is not configured');
        const result = { success: false, error: errorMsg };
        if (jobId) backupJobManager.completeJob(jobId, result);
        await this.updateBackupJobFailed(correlationId, errorMsg, 'R2 storage environment variables not set');
        return result;
      }
      
      this.log('CONFIG', 'R2 storage is configured and ready');
      updateProgress('dumping', 'Starting streaming backup (memory-efficient)...', 15);

      // Use streaming approach for large databases - pipes pg_dump through gzip directly to R2
      const streamingResult = await this.createStreamingBackup(
        databaseUrl,
        filename,
        (stage, message, progress) => {
          updateProgress(stage as BackupJobStatus, message, progress);
        }
      );

      if (!streamingResult.success) {
        const errorMsg = streamingResult.error || 'Streaming backup failed';
        const result = { success: false, error: errorMsg };
        if (jobId) backupJobManager.completeJob(jobId, result);
        await this.updateBackupJobFailed(correlationId, errorMsg, errorMsg);
        return result;
      }

      const backupDuration = streamingResult.duration;

      this.log('VERIFY', 'Verifying uploaded backup integrity (gzip header check)...');
      const verification = await r2Storage.verifyGzipHeader(filename);
      if (!verification.valid) {
        const errorMsg = `Backup uploaded but failed integrity check: ${verification.error}`;
        this.logError('VERIFY', errorMsg);
        this.log('VERIFY', 'Deleting corrupted backup from R2...');
        await r2Storage.deleteFile(filename);
        const result = { success: false, error: errorMsg };
        if (jobId) backupJobManager.completeJob(jobId, result);
        await this.updateBackupJobFailed(correlationId, errorMsg, errorMsg);
        return result;
      }
      this.log('VERIFY', 'Backup integrity verified — valid gzip file');

      this.log('COMPLETE', `Streaming backup completed successfully`, {
        type: backupType,
        filename,
        compressedSizeMB: (streamingResult.totalBytes / 1024 / 1024).toFixed(2),
        totalDurationSec: (backupDuration / 1000).toFixed(1)
      });

      // Update persistent job record with success
      try {
        await storage.updateBackupJob(correlationId, {
          status: 'completed',
          fileSizeBytes: String(streamingResult.totalBytes),
          durationMs: String(backupDuration),
          metadata: {
            streamingBackup: true,
            compressedBytes: streamingResult.totalBytes,
          },
        });
      } catch (dbError) {
        this.logError('DB_LOG', 'Failed to update backup job record', dbError);
      }

      this.log('CLEANUP', 'Starting old backup cleanup...');
      await this.cleanupOldBackups();

      const result = {
        success: true,
        filename,
        size: streamingResult.totalBytes,
        type: backupType,
        duration: backupDuration,
      };

      if (jobId) backupJobManager.completeJob(jobId, result);

      return result;
    } catch (error: any) {
      const totalDuration = Date.now() - overallStartTime;
      const userFriendlyError = this.getUserFriendlyError(error);
      this.logError('FAILED', `Backup failed after ${(totalDuration / 1000).toFixed(1)}s`, {
        error: error.message,
        stack: error.stack
      });
      
      await this.updateBackupJobFailed(correlationId, userFriendlyError, error.stack || error.message, totalDuration);
      
      const result = { success: false, error: userFriendlyError, duration: totalDuration };
      if (jobId) backupJobManager.completeJob(jobId, result);
      return result;
    }
  }

  private getUserFriendlyError(error: any): string {
    const message = error.message || String(error);
    if (message.includes('pg_dump')) {
      return 'Database export failed. Please try again or contact support.';
    }
    if (message.includes('R2') || message.includes('upload') || message.includes('S3')) {
      return 'Failed to upload backup to cloud storage. Please check your storage configuration.';
    }
    if (message.includes('timeout') || message.includes('Timeout')) {
      return 'Backup operation timed out. The database may be too large or the connection is slow.';
    }
    if (message.includes('permission') || message.includes('Permission') || message.includes('access')) {
      return 'Permission denied. Please check database and storage access rights.';
    }
    return 'Backup failed. Please try again or contact support if the issue persists.';
  }

  private async updateBackupJobFailed(correlationId: string, userError: string, technicalDetails: string, durationMs?: number): Promise<void> {
    try {
      await storage.updateBackupJob(correlationId, {
        status: 'failed',
        errorMessage: userError,
        errorDetails: technicalDetails,
        durationMs: durationMs ? String(durationMs) : undefined,
      });
    } catch (dbError) {
      this.logError('DB_LOG', 'Failed to update backup job failure record', dbError);
    }
  }

  async listBackups(): Promise<BackupFile[]> {
    const isConfigured = await r2Storage.ensureInitialized();
    if (!isConfigured) {
      this.logError('LIST', 'R2 storage not configured');
      return [];
    }

    const result = await r2Storage.listFiles(BACKUP_PREFIX);
    
    if (!result.success || !result.files) {
      this.logError('LIST', 'Failed to list backups from R2', result.error);
      return [];
    }

    return result.files
      .filter(f => f.key.endsWith(".sql.gz"))
      .map(f => {
        let type: "daily" | "weekly" | "monthly" = "daily";
        if (f.key.includes("/weekly/")) type = "weekly";
        if (f.key.includes("/monthly/")) type = "monthly";
        
        return {
          key: f.key,
          size: f.size,
          lastModified: f.lastModified,
          type,
        };
      })
      .sort((a, b) => b.lastModified.getTime() - a.lastModified.getTime());
  }

  async cleanupOldBackups(): Promise<{ deleted: number; errors: number }> {
    const now = new Date();
    const backups = await this.listBackups();
    
    let deleted = 0;
    let errors = 0;

    for (const backup of backups) {
      const retentionDays = RETENTION_DAYS[backup.type];
      const ageMs = now.getTime() - backup.lastModified.getTime();
      const ageDays = ageMs / (1000 * 60 * 60 * 24);

      if (ageDays > retentionDays) {
        this.log('CLEANUP', `Deleting old ${backup.type} backup: ${backup.key} (${ageDays.toFixed(1)} days old)`);
        
        const deleteResult = await r2Storage.deleteFile(backup.key);
        if (deleteResult.success) {
          deleted++;
        } else {
          this.logError('CLEANUP', `Failed to delete ${backup.key}`, deleteResult.error);
          errors++;
        }
      }
    }

    if (deleted > 0) {
      this.log('CLEANUP', `Cleanup complete: ${deleted} old backups deleted`);
    } else {
      this.log('CLEANUP', 'No old backups to clean up');
    }

    return { deleted, errors };
  }

  async getBackupStats(): Promise<{
    totalBackups: number;
    totalSize: number;
    byType: { daily: number; weekly: number; monthly: number };
    oldestBackup: Date | null;
    newestBackup: Date | null;
  }> {
    const backups = await this.listBackups();
    
    const stats = {
      totalBackups: backups.length,
      totalSize: backups.reduce((sum, b) => sum + b.size, 0),
      byType: { daily: 0, weekly: 0, monthly: 0 },
      oldestBackup: backups.length > 0 ? backups[backups.length - 1].lastModified : null,
      newestBackup: backups.length > 0 ? backups[0].lastModified : null,
    };

    for (const backup of backups) {
      stats.byType[backup.type]++;
    }

    return stats;
  }

  async restoreBackup(backupKey: string, triggeredBy: string = 'manual'): Promise<RestoreResult> {
    const overallStartTime = Date.now();
    const correlationId = `restore_${Date.now()}_${Math.random().toString(36).substring(2, 8)}`;
    
    // Extract backup type from key
    let backupType: 'daily' | 'weekly' | 'monthly' = 'daily';
    if (backupKey.includes('/weekly/')) backupType = 'weekly';
    if (backupKey.includes('/monthly/')) backupType = 'monthly';
    
    this.log('RESTORE_START', `Beginning restore from backup`, { backupKey, correlationId });

    // Create persistent restore job record
    try {
      await storage.createBackupJob({
        correlationId,
        operation: 'restore',
        status: 'running',
        backupType,
        backupKey,
        triggeredBy,
      });
    } catch (dbError) {
      this.logError('DB_LOG', 'Failed to create restore job record', dbError);
    }

    try {
      const databaseUrl = process.env.DATABASE_URL;
      if (!databaseUrl) {
        const errorMsg = "Database connection not configured";
        this.logError('RESTORE_CONFIG', 'DATABASE_URL environment variable not set');
        await this.updateBackupJobFailed(correlationId, errorMsg, 'DATABASE_URL environment variable not set');
        return { success: false, error: errorMsg };
      }

      const isConfigured = await r2Storage.ensureInitialized();
      if (!isConfigured) {
        const errorMsg = "Cloud storage not configured";
        this.logError('RESTORE_CONFIG', 'R2 storage not configured');
        await this.updateBackupJobFailed(correlationId, errorMsg, 'R2 storage environment variables not set');
        return { success: false, error: errorMsg };
      }

      this.setRestoreProgress('Downloading', 1, 8, 5, 'Downloading backup from cloud storage...');
      this.log('RESTORE_DOWNLOAD', `Downloading backup from R2...`, { backupKey });
      const downloadStartTime = Date.now();
      
      const downloadResult = await r2Storage.getFile(backupKey);
      if (!downloadResult.success || !downloadResult.data) {
        const errorMsg = "Failed to download backup file from cloud storage";
        this.logError('RESTORE_DOWNLOAD', 'Failed to download backup', downloadResult.error);
        this.clearRestoreProgress(errorMsg);
        await this.updateBackupJobFailed(correlationId, errorMsg, downloadResult.error || 'R2 getFile failed');
        return { success: false, error: errorMsg };
      }

      const downloadDuration = Date.now() - downloadStartTime;
      const sizeMB = (downloadResult.data.length / 1024 / 1024).toFixed(1);
      this.log('RESTORE_DOWNLOAD', `Downloaded in ${(downloadDuration / 1000).toFixed(1)}s`, {
        sizeMB
      });
      this.setRestoreProgress('Downloading', 1, 8, 15, `Downloaded ${sizeMB} MB`);

      this.log('RESTORE_DATA', `Starting data-only restore (streaming)...`);
      const restoreStartTime = Date.now();
      
      const { duration: restoreDuration, verificationReport } = await this.runStreamingDataRestore(databaseUrl, downloadResult.data);

      const totalDuration = Date.now() - overallStartTime;

      this.log('RESTORE_COMPLETE', `Restore completed successfully`, {
        backupKey,
        downloadDurationSec: (downloadDuration / 1000).toFixed(1),
        restoreDurationSec: (restoreDuration / 1000).toFixed(1),
        totalDurationSec: (totalDuration / 1000).toFixed(1)
      });

      try {
        await storage.updateBackupJob(correlationId, {
          status: 'completed',
          fileSizeBytes: String(downloadResult.data.length),
          durationMs: String(totalDuration),
          metadata: {
            downloadDurationMs: downloadDuration,
            restoreDurationMs: restoreDuration,
          },
        });
      } catch (dbError) {
        this.logError('DB_LOG', 'Failed to update restore job record', dbError);
      }

      this.clearRestoreProgress(undefined, verificationReport);
      return { success: true, duration: totalDuration };
    } catch (error: any) {
      const totalDuration = Date.now() - overallStartTime;
      const userFriendlyError = this.getRestoreUserFriendlyError(error);
      this.logError('RESTORE_FAILED', `Restore failed after ${(totalDuration / 1000).toFixed(1)}s`, {
        error: error.message,
        stack: error.stack
      });
      this.clearRestoreProgress(userFriendlyError);
      await this.updateBackupJobFailed(correlationId, userFriendlyError, error.stack || error.message, totalDuration);
      return { success: false, error: userFriendlyError, duration: totalDuration };
    }
  }

  private getRestoreUserFriendlyError(error: any): string {
    const message = error.message || String(error);
    if (message.includes('psql') || message.includes('PSQL')) {
      return 'Database restore failed. The backup file may be corrupted or incompatible.';
    }
    if (message.includes('gunzip') || message.includes('decompress') || message.includes('incorrect header')) {
      return 'Failed to decompress backup file. The file may be corrupted.';
    }
    if (message.includes('download') || message.includes('R2') || message.includes('S3')) {
      return 'Failed to download backup from cloud storage.';
    }
    if (message.includes('timeout') || message.includes('Timeout')) {
      return 'Restore operation timed out. The backup may be too large.';
    }
    return 'Restore failed. Please try again or contact support.';
  }

  private async runPsqlCommand(databaseUrl: string, sql: string, label: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const errorChunks: string[] = [];

      const psql = spawn('psql', [databaseUrl, '-v', 'ON_ERROR_STOP=1'], {
        stdio: ['pipe', 'pipe', 'pipe'],
      });

      const timeoutId = setTimeout(() => {
        psql.kill('SIGTERM');
        reject(new Error(`${label} timed out`));
      }, PG_DUMP_TIMEOUT_MS);

      psql.stderr.on('data', (chunk: Buffer) => {
        const text = chunk.toString();
        if (!text.includes('NOTICE:')) {
          errorChunks.push(text);
        }
      });

      psql.on('close', (code) => {
        clearTimeout(timeoutId);
        const criticalErrors = errorChunks.filter(e =>
          e.includes('ERROR') || e.includes('FATAL')
        );
        if (code !== 0 || criticalErrors.length > 0) {
          const errorMsg = criticalErrors.join('\n') || `psql exited with code ${code}`;
          this.logError(label, `Failed`, errorMsg);
          reject(new Error(`${label} failed: ${errorMsg}`));
          return;
        }
        resolve();
      });

      psql.on('error', (error) => {
        clearTimeout(timeoutId);
        reject(new Error(`${label} process error: ${error.message}`));
      });

      psql.stdin.write(sql);
      psql.stdin.end();
    });
  }

  private async runStreamingDataRestore(databaseUrl: string, compressedData: Buffer): Promise<{ duration: number }> {
    const startTime = Date.now();

    this.setRestoreProgress('Preparing', 2, 8, 18, 'Getting list of database tables...');
    this.log('RESTORE_DATA', 'Step 1: Getting list of tables...');
    const tableListResult = await new Promise<string>((resolve, reject) => {
      const psql = spawn('psql', [databaseUrl, '-t', '-A', '-c',
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename != 'drizzle.__drizzle_migrations' ORDER BY tablename"
      ], { stdio: ['pipe', 'pipe', 'pipe'] });
      let output = '';
      psql.stdout.on('data', (d: Buffer) => { output += d.toString(); });
      psql.on('close', () => resolve(output.trim()));
      psql.on('error', reject);
    });
    const tables = tableListResult.split('\n').filter(t => t.trim());
    this.log('RESTORE_DATA', `Found ${tables.length} tables`);

    this.setRestoreProgress('Disabling Constraints', 3, 8, 25, `Disabling FK constraints on ${tables.length} tables...`);
    this.log('RESTORE_DATA', 'Step 2: Disabling triggers and FK constraints...');
    const disableTriggersSQL = tables
      .map(t => `ALTER TABLE "${t}" DISABLE TRIGGER ALL;`)
      .join('\n');
    await this.runPsqlCommand(databaseUrl, disableTriggersSQL, 'RESTORE_DISABLE_TRIGGERS');

    this.setRestoreProgress('Truncating Tables', 4, 8, 28, 'Saving active sessions...');
    this.log('RESTORE_DATA', 'Step 3a: Saving active sessions before truncation...');
    let savedSessions = '';
    try {
      const dumpSessions = await new Promise<string>((resolve, reject) => {
        const psql = spawn('psql', [databaseUrl, '-t', '-A', '-c',
          "SELECT COUNT(*) FROM sessions"
        ], { stdio: ['pipe', 'pipe', 'pipe'] });
        let output = '';
        psql.stdout.on('data', (d: Buffer) => { output += d.toString(); });
        psql.on('close', (code) => {
          if (code !== 0) reject(new Error(`Session count query failed with code ${code}`));
          else resolve(output.trim());
        });
        psql.on('error', reject);
      });
      const sessionCount = parseInt(dumpSessions) || 0;
      if (sessionCount > 0) {
        savedSessions = await new Promise<string>((resolve, reject) => {
          const psql = spawn('psql', [databaseUrl, '-c',
            "COPY sessions TO STDOUT"
          ], { stdio: ['pipe', 'pipe', 'pipe'] });
          let output = '';
          psql.stdout.on('data', (d: Buffer) => { output += d.toString(); });
          psql.on('close', (code) => {
            if (code !== 0) reject(new Error(`Session export failed with code ${code}`));
            else resolve(output);
          });
          psql.on('error', reject);
        });
        this.log('RESTORE_DATA', `Saved ${sessionCount} active sessions (${savedSessions.length} bytes)`);
      }
    } catch (e) {
      this.log('RESTORE_DATA', `Warning: Could not save sessions: ${e}`);
    }

    this.setRestoreProgress('Truncating Tables', 4, 8, 30, `Emptying ${tables.length} tables...`);
    this.log('RESTORE_DATA', 'Step 3b: Truncating all tables (CASCADE)...');
    const truncateSQL = tables
      .map(t => `TRUNCATE TABLE "${t}" CASCADE;`)
      .join('\n');
    await this.runPsqlCommand(databaseUrl, truncateSQL, 'RESTORE_TRUNCATE');

    if (savedSessions.trim()) {
      this.setRestoreProgress('Truncating Tables', 4, 8, 33, 'Restoring active sessions...');
      this.log('RESTORE_DATA', 'Step 3c: Restoring saved sessions...');
      try {
        await new Promise<void>((resolve, reject) => {
          const psql = spawn('psql', [databaseUrl, '-c',
            "COPY sessions FROM STDIN"
          ], { stdio: ['pipe', 'pipe', 'pipe'] });
          psql.on('close', (code) => {
            if (code === 0) resolve();
            else reject(new Error(`Session restore failed with code ${code}`));
          });
          psql.on('error', reject);
          psql.stdin.write(savedSessions);
          psql.stdin.end();
        });
        this.log('RESTORE_DATA', 'Sessions restored successfully');
      } catch (e) {
        this.log('RESTORE_DATA', `Warning: Could not restore sessions: ${e}`);
      }
    }

    this.setRestoreProgress('Restoring Data', 5, 8, 35, 'Streaming data into database...');
    this.log('RESTORE_DATA', 'Step 4: Streaming data into database...');
    const { dataLines, errorCount, sampleErrors } = await this.streamFilteredDataToPsql(databaseUrl, compressedData);
    this.log('RESTORE_DATA', `Streamed ${dataLines} data lines`, {
      errorCount,
      sampleErrors: sampleErrors.length > 0 ? sampleErrors : undefined
    });

    this.setRestoreProgress('Enabling Constraints', 6, 8, 90, 'Re-enabling FK constraints and triggers...');
    this.log('RESTORE_DATA', 'Step 5: Re-enabling triggers and FK constraints...');
    const enableTriggersSQL = tables
      .map(t => `ALTER TABLE "${t}" ENABLE TRIGGER ALL;`)
      .join('\n');
    await this.runPsqlCommand(databaseUrl, enableTriggersSQL, 'RESTORE_ENABLE_TRIGGERS');

    this.setRestoreProgress('Resetting Sequences', 7, 8, 95, 'Resetting auto-increment counters...');
    this.log('RESTORE_DATA', 'Step 6: Resetting sequences...');
    const resetSeqSQL = `
DO $$
DECLARE
  r RECORD;
  max_val BIGINT;
BEGIN
  FOR r IN
    SELECT s.relname AS seq_name, t.relname AS table_name, a.attname AS column_name
    FROM pg_class s
    JOIN pg_depend d ON d.objid = s.oid
    JOIN pg_class t ON d.refobjid = t.oid
    JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
    WHERE s.relkind = 'S' AND t.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'public')
  LOOP
    EXECUTE format('SELECT COALESCE(MAX(%I), 0) FROM %I', r.column_name, r.table_name) INTO max_val;
    IF max_val > 0 THEN
      EXECUTE format('SELECT setval(%L, %s)', r.seq_name, max_val);
    END IF;
  END LOOP;
END$$;
`;
    await this.runPsqlCommand(databaseUrl, resetSeqSQL, 'RESTORE_RESET_SEQUENCES');

    this.setRestoreProgress('Verifying Data', 8, 8, 97, 'Scanning backup for expected row counts...');
    this.log('RESTORE_DATA', 'Step 7: Verifying restored row counts...');
    let verificationReport: VerificationResult[] | undefined;
    try {
      const expectedCounts = await this.extractExpectedRowCounts(compressedData);
      this.log('RESTORE_DATA', `Extracted expected counts for ${expectedCounts.size} tables`);

      if (expectedCounts.size > 0) {
        this.setRestoreProgress('Verifying Data', 8, 8, 98, `Checking row counts for ${expectedCounts.size} tables...`);
        verificationReport = await this.verifyRestoredCounts(databaseUrl, expectedCounts);

        const mismatches = verificationReport.filter(r => r.status === 'mismatch');
        this.log('RESTORE_DATA', `Verification: ${verificationReport.filter(r => r.status === 'ok').length} OK, ${mismatches.length} mismatch(es)`);

        if (mismatches.length > 0) {
          this.setRestoreProgress('Auto-Recovering', 8, 8, 98, `Fixing ${mismatches.length} table(s) with row count mismatches...`);
          this.log('RESTORE_DATA', `Auto-recovering ${mismatches.length} table(s): ${mismatches.map(m => m.tableName).join(', ')}`);

          for (const mismatch of mismatches) {
            this.log('RESTORE_DATA', `Recovering table "${mismatch.tableName}": expected ${mismatch.expected}, got ${mismatch.actual}`);
            try {
              await this.recoverMismatchedTable(databaseUrl, mismatch.tableName, compressedData);
              const rechecked = await this.verifyRestoredCounts(databaseUrl, new Map([[mismatch.tableName, mismatch.expected]]));
              const result = rechecked[0];
              const idx = verificationReport.findIndex(r => r.tableName === mismatch.tableName);
              if (result && result.actual === mismatch.expected) {
                verificationReport[idx] = { ...result, status: 'recovered' };
                this.log('RESTORE_DATA', `Recovered table "${mismatch.tableName}" successfully`);
              } else {
                verificationReport[idx] = { ...mismatch, actual: result?.actual ?? 0, status: 'failed' };
                this.log('RESTORE_DATA', `Recovery failed for "${mismatch.tableName}": got ${result?.actual ?? 0}`);
              }
            } catch (recoverErr: any) {
              const idx = verificationReport.findIndex(r => r.tableName === mismatch.tableName);
              verificationReport[idx] = { ...mismatch, status: 'failed' };
              this.log('RESTORE_DATA', `Recovery error for "${mismatch.tableName}": ${recoverErr.message}`);
            }
          }
        }
      }
    } catch (verifyErr: any) {
      this.log('RESTORE_DATA', `Warning: Verification step failed: ${verifyErr.message}`);
    }

    const duration = Date.now() - startTime;
    this.log('RESTORE_DATA', `Data-only restore completed in ${(duration / 1000).toFixed(1)}s`, {
      tables: tables.length,
      dataLines,
      errorCount,
      verificationSummary: verificationReport ? {
        ok: verificationReport.filter(r => r.status === 'ok').length,
        recovered: verificationReport.filter(r => r.status === 'recovered').length,
        failed: verificationReport.filter(r => r.status === 'failed').length,
      } : 'skipped',
    });
    return { duration, verificationReport };
  }

  private async extractExpectedRowCounts(compressedData: Buffer): Promise<Map<string, number>> {
    return new Promise((resolve, reject) => {
      const counts = new Map<string, number>();
      const preservedTables = new Set(['sessions']);
      let inCopyBlock = false;
      let currentTable = '';
      let currentCount = 0;

      const gunzipStream = createGunzip();
      const sourceStream = Readable.from(compressedData);
      const rl = readline.createInterface({ input: sourceStream.pipe(gunzipStream), crlfDelay: Infinity });

      rl.on('line', (line: string) => {
        if (inCopyBlock) {
          if (line === '\\.') {
            inCopyBlock = false;
            if (currentTable && !preservedTables.has(currentTable) && currentCount > 0) {
              counts.set(currentTable, currentCount);
            }
            currentCount = 0;
          } else {
            currentCount++;
          }
          return;
        }
        if (line.startsWith('COPY ') && line.includes(' FROM stdin')) {
          const tableMatch = line.match(/COPY\s+(?:public\.)?(?:"([^"]+)"|(\S+))\s/);
          currentTable = tableMatch ? (tableMatch[1] || tableMatch[2] || '') : '';
          if (currentTable) {
            inCopyBlock = true;
            currentCount = 0;
          }
        }
      });

      rl.on('close', () => resolve(counts));
      rl.on('error', reject);
      gunzipStream.on('error', reject);
    });
  }

  private async verifyRestoredCounts(
    databaseUrl: string,
    expectedCounts: Map<string, number>
  ): Promise<VerificationResult[]> {
    const results: VerificationResult[] = [];
    for (const [tableName, expected] of expectedCounts.entries()) {
      try {
        const actual = await new Promise<number>((resolve, reject) => {
          const psql = spawn('psql', [databaseUrl, '-t', '-A', '-c',
            `SELECT COUNT(*) FROM "${tableName}"`
          ], { stdio: ['pipe', 'pipe', 'pipe'] });
          let output = '';
          psql.stdout.on('data', (d: Buffer) => { output += d.toString(); });
          psql.on('close', (code) => {
            if (code !== 0) reject(new Error(`Count query failed for ${tableName}`));
            else resolve(parseInt(output.trim()) || 0);
          });
          psql.on('error', reject);
        });
        results.push({ tableName, expected, actual, status: actual === expected ? 'ok' : 'mismatch' });
      } catch {
        results.push({ tableName, expected, actual: 0, status: 'failed' });
      }
    }
    return results;
  }

  private async recoverMismatchedTable(
    databaseUrl: string,
    tableName: string,
    compressedData: Buffer
  ): Promise<void> {
    await this.runPsqlCommand(databaseUrl, `ALTER TABLE "${tableName}" DISABLE TRIGGER ALL;`, 'RECOVERY_DISABLE_TRIGGER');
    await this.runPsqlCommand(databaseUrl, `TRUNCATE TABLE "${tableName}" CASCADE;`, 'RECOVERY_TRUNCATE');

    await new Promise<void>((resolve, reject) => {
      let inCopyBlock = false;
      let isTargetTable = false;
      let settled = false;

      const gunzipStream = createGunzip();
      const sourceStream = Readable.from(compressedData);
      const psql = spawn('psql', [databaseUrl], { stdio: ['pipe', 'pipe', 'pipe'] });

      const finish = (err?: Error) => {
        if (settled) return;
        settled = true;
        if (err) reject(err);
      };

      psql.stderr.on('data', (chunk: Buffer) => {
        const text = chunk.toString();
        if (text.includes('FATAL')) {
          psql.kill('SIGTERM');
          gunzipStream.destroy();
          finish(new Error(`Recovery fatal error for "${tableName}": ${text.trim()}`));
        }
      });
      psql.on('error', (error) => { gunzipStream.destroy(); finish(new Error(`psql error: ${error.message}`)); });
      psql.on('close', (code) => {
        if (!settled) {
          settled = true;
          if (code !== 0) reject(new Error(`Recovery psql exited with code ${code} for "${tableName}"`));
          else resolve();
        }
      });

      const rl = readline.createInterface({ input: sourceStream.pipe(gunzipStream), crlfDelay: Infinity });

      rl.on('line', (line: string) => {
        if (inCopyBlock) {
          if (line === '\\.') {
            inCopyBlock = false;
            if (isTargetTable) psql.stdin.write(line + '\n');
            isTargetTable = false;
          } else if (isTargetTable) {
            psql.stdin.write(line + '\n');
          }
          return;
        }
        if (line.startsWith('COPY ') && line.includes(' FROM stdin')) {
          const tableMatch = line.match(/COPY\s+(?:public\.)?(?:"([^"]+)"|(\S+))\s/);
          const tName = tableMatch ? (tableMatch[1] || tableMatch[2] || '') : '';
          inCopyBlock = true;
          isTargetTable = tName === tableName;
          if (isTargetTable) psql.stdin.write(line + '\n');
        }
      });
      rl.on('close', () => { psql.stdin.end(); });
      rl.on('error', (err) => { psql.kill('SIGTERM'); finish(new Error(`Stream read error: ${err.message}`)); });
      gunzipStream.on('error', (err) => { psql.kill('SIGTERM'); finish(new Error(`Decompression error: ${err.message}`)); });
    });

    await this.runPsqlCommand(databaseUrl, `ALTER TABLE "${tableName}" ENABLE TRIGGER ALL;`, 'RECOVERY_ENABLE_TRIGGER');
  }

  private async streamFilteredDataToPsql(
    databaseUrl: string,
    compressedData: Buffer
  ): Promise<{ dataLines: number; errorCount: number; sampleErrors: string[] }> {
    return new Promise((resolve, reject) => {
      let dataLines = 0;
      let errorCount = 0;
      const sampleErrors: string[] = [];
      let inCopyBlock = false;
      let skipCopyBlock = false;
      let settled = false;
      let currentTable = '';
      let tableCount = 0;
      let lastProgressUpdate = 0;
      const preservedTables = new Set(['sessions']);

      const finish = (err?: Error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutId);
        if (err) reject(err); 
      };

      const gunzipStream = createGunzip();
      const sourceStream = Readable.from(compressedData);

      const psql = spawn('psql', [databaseUrl], {
        stdio: ['pipe', 'pipe', 'pipe'],
      });
      psql.stdin.setMaxListeners(0);

      const timeoutId = setTimeout(() => {
        psql.kill('SIGTERM');
        gunzipStream.destroy();
        finish(new Error('Streaming data restore timed out'));
      }, PG_DUMP_TIMEOUT_MS);

      psql.stderr.on('data', (chunk: Buffer) => {
        const text = chunk.toString();
        if (text.includes('FATAL')) {
          sampleErrors.push(text.trim());
          psql.kill('SIGTERM');
          gunzipStream.destroy();
          finish(new Error(`Data restore fatal error: ${text.trim()}`));
          return;
        }
        if (text.includes('ERROR')) {
          errorCount++;
          if (errorCount <= 10) {
            sampleErrors.push(text.trim());
          }
        }
      });

      psql.on('error', (error) => {
        gunzipStream.destroy();
        finish(new Error(`psql process error: ${error.message}`));
      });

      psql.on('close', (code) => {
        if (settled) return;
        clearTimeout(timeoutId);
        if (code !== 0 && errorCount === 0) {
          settled = true;
          reject(new Error(`psql exited with code ${code} during data restore`));
          return;
        }
        settled = true;
        resolve({ dataLines, errorCount, sampleErrors });
      });

      const writeLine = (line: string) => {
        dataLines++;
        const canContinue = psql.stdin.write(line + '\n');
        if (!canContinue) {
          rl.pause();
          psql.stdin.once('drain', () => {
            rl.resume();
          });
        }
      };

      const rl = readline.createInterface({
        input: sourceStream.pipe(gunzipStream),
        crlfDelay: Infinity,
      });

      rl.on('line', (line: string) => {
        if (inCopyBlock) {
          if (line === '\\.') {
            inCopyBlock = false;
            if (skipCopyBlock) {
              skipCopyBlock = false;
              return;
            }
            writeLine(line);
          } else if (!skipCopyBlock) {
            writeLine(line);
          }
          return;
        }

        if (line.startsWith('COPY ') && line.includes(' FROM stdin')) {
          inCopyBlock = true;
          tableCount++;
          const tableMatch = line.match(/COPY\s+(?:public\.)?(\S+)/);
          currentTable = tableMatch ? tableMatch[1] : `table ${tableCount}`;
          if (preservedTables.has(currentTable)) {
            skipCopyBlock = true;
            this.log('RESTORE_DATA', `Skipping COPY data for preserved table: ${currentTable} (keeping existing data)`);
            return;
          }
          const now = Date.now();
          if (now - lastProgressUpdate > 500) {
            lastProgressUpdate = now;
            const progressPct = Math.min(35 + Math.round((tableCount / Math.max(tableCount + 5, 30)) * 50), 85);
            this.setRestoreProgress('Restoring Data', 5, 8, progressPct, `Copying ${currentTable} (${tableCount} tables done, ${dataLines.toLocaleString()} rows)...`);
          }
          writeLine(line);
          return;
        }

        if (line.startsWith('INSERT INTO ')) {
          writeLine(line);
          return;
        }

        if (line.startsWith('SELECT pg_catalog.setval(')) {
          writeLine(line);
          return;
        }
      });

      rl.on('close', () => {
        psql.stdin.end();
      });

      rl.on('error', (err) => {
        psql.kill('SIGTERM');
        finish(new Error(`Stream read error: ${err.message}`));
      });

      gunzipStream.on('error', (err) => {
        psql.kill('SIGTERM');
        finish(new Error(`Decompression error: ${err.message}`));
      });
    });
  }
}

export const databaseBackupService = new DatabaseBackupService();
