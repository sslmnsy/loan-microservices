import { Injectable, Logger, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { createKafkaClient } from '../common/kafka.provider';
import { v4 as uuid } from 'uuid';
import type { Producer, Consumer } from 'kafkajs';

interface ReplyContext {
  resolve: (value: any) => void;
  reject: (error: any) => void;
  timer: NodeJS.Timeout;
}

const REPLY_TOPIC = 'loan.replies';

@Injectable()
export class LoanSaga implements OnModuleInit, OnModuleDestroy {
  private logger = new Logger('LoanSaga');

  private kafkaBroker = process.env.KAFKA_BROKER || 'kafka:9092';

  private producer!: Producer;
  private replyConsumer!: Consumer;
  private pendingReplies: Map<string, ReplyContext> = new Map();

  async onModuleInit() {
    const kafka = createKafkaClient([this.kafkaBroker]);

    // Single persistent producer
    this.producer = kafka.producer();
    await this.producer.connect();

    // Single persistent reply consumer — started ONCE at app startup
    this.replyConsumer = kafka.consumer({ groupId: 'loan-saga-replies' });
    await this.replyConsumer.connect();
    await this.replyConsumer.subscribe({ topic: REPLY_TOPIC, fromBeginning: false });

    await this.replyConsumer.run({
      eachMessage: async ({ message }) => {
        const correlationId = message.key?.toString();
        if (!correlationId) return;

        const ctx = this.pendingReplies.get(correlationId);
        if (!ctx) return;

        clearTimeout(ctx.timer);
        this.pendingReplies.delete(correlationId);

        try {
          const payload = JSON.parse(message.value!.toString());
          ctx.resolve(payload);
        } catch (err) {
          ctx.reject(err);
        }
      },
    });

    this.logger.log(`LoanSaga initialized, reply consumer on ${REPLY_TOPIC}`);
  }

  async onModuleDestroy() {
    // Reject all pending replies
    for (const [key, ctx] of this.pendingReplies.entries()) {
      clearTimeout(ctx.timer);
      ctx.reject(new Error('Kafka client shutting down'));
      this.pendingReplies.delete(key);
    }
    await this.replyConsumer?.disconnect();
    await this.producer?.disconnect();
  }

  // Register a pending reply and return a promise that resolves when the reply arrives
  private waitForReply(applicationId: string, timeoutMs = 30000): Promise<any> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingReplies.delete(applicationId);
        reject(new Error(`Timeout waiting for reply for ${applicationId}`));
      }, timeoutMs);

      this.pendingReplies.set(applicationId, { resolve, reject, timer });
    });
  }

  private async auditLog(applicationId: string, eventName: string, payload: any) {
    await this.producer.send({
      topic: 'audit.logged',
      messages: [{
        key: applicationId,
        value: JSON.stringify({ applicationId, eventName, payload, recordedAt: new Date().toISOString() }),
      }],
    });
  }

  private async cancelLoan(applicationId: string, reason: string) {
    await this.producer.send({
      topic: 'loan.cancelled',
      messages: [{
        key: applicationId,
        value: JSON.stringify({ applicationId, reason, cancelledAt: new Date().toISOString() }),
      }],
    });
  }

  async execute(applyLoanDto: any) {
    const applicationId = applyLoanDto.applicationId || uuid();
    this.logger.log(`Starting saga for ${applicationId}`);

    try {

      // =====================================================
      // KYC
      // Register reply handler BEFORE publishing so no reply is missed
      // =====================================================
      const kycReply = this.waitForReply(applicationId);

      await this.producer.send({
        topic: 'loan.requested',
        messages: [{
          key: applicationId,
          value: JSON.stringify({ applicationId, ...applyLoanDto }),
          headers: { 'reply-to': REPLY_TOPIC },
        }],
      });

      this.logger.log(`loan.requested emitted for ${applicationId}`);

      const kyc = await kycReply;
      this.logger.log(`KYC result for ${applicationId}: ${kyc.kycStatus}`);

      if (kyc.kycStatus !== 'PASSED') {
        await this.cancelLoan(applicationId, 'KYC_FAILED');
        await this.auditLog(applicationId, 'loan.cancelled', kyc);
        return { applicationId, status: 'REJECTED', reason: 'KYC_FAILED' };
      }

      // =====================================================
      // CREDIT
      // Credit service reads reply-to from kyc.completed and replies here
      // =====================================================
      const creditReply = this.waitForReply(applicationId);
      const credit = await creditReply;
      this.logger.log(`Credit result for ${applicationId}: score=${credit.score}`);

      if (credit.decision === 'FAIL') {
        await this.cancelLoan(applicationId, 'CREDIT_REJECT');
        await this.auditLog(applicationId, 'loan.cancelled', credit);
        return { applicationId, status: 'REJECTED', reason: 'CREDIT_FAIL' };
      }

      // =====================================================
      // RISK
      // =====================================================
      const riskReply = this.waitForReply(applicationId);
      const risk = await riskReply;
      this.logger.log(`Risk result for ${applicationId}: ${risk.risk}`);

      // =====================================================
      // BLACKLIST
      // =====================================================
      const blacklistReply = this.waitForReply(applicationId);
      const blacklist = await blacklistReply;
      this.logger.log(`Blacklist result for ${applicationId}: blacklisted=${blacklist.blacklisted}`);

      if (blacklist.blacklisted) {
        await this.cancelLoan(applicationId, 'BLACKLISTED');
        await this.auditLog(applicationId, 'compensation.blacklist', blacklist);

        await this.producer.send({
          topic: 'loan.rolledback',
          messages: [{
            key: applicationId,
            value: JSON.stringify({ applicationId, rolledBackAt: new Date().toISOString() }),
          }],
        });

        return { applicationId, status: 'REJECTED', reason: 'BLACKLISTED' };
      }

      // =====================================================
      // APPROVED
      // =====================================================
      await this.producer.send({
        topic: 'loan.approved',
        messages: [{
          key: applicationId,
          value: JSON.stringify({ applicationId, approvedAt: new Date().toISOString() }),
        }],
      });

      await this.auditLog(applicationId, 'loan.approved', {});
      this.logger.log(`Loan APPROVED for ${applicationId}`);

      return { applicationId, status: 'APPROVED' };

    } catch (err: any) {
      this.logger.error(`Saga error for ${applicationId}: ${err.message || err}`);

      try {
        await this.cancelLoan(applicationId, 'SAGA_ERROR');
        await this.auditLog(applicationId, 'saga.error', String(err));
      } catch {}

      return { applicationId, status: 'ERROR', message: String(err) };
    }
  }
}