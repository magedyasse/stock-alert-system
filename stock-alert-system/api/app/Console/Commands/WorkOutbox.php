<?php

namespace App\Console\Commands;

use App\Services\AlertCache;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Redis;

/**
 * T1 fix: copy outbox rows into Redis.
 *
 * Rows are claimed with SELECT ... FOR UPDATE SKIP LOCKED so several workers
 * can run at once without handing the same row to two of them. A row is marked
 * processed only after Redis accepted it; if Redis is down the transaction rolls
 * back and the same rows are retried on the next pass.
 *
 * Re-delivering a row is harmless: the Redis write is the same ZADD/HSET twice,
 * which leaves Redis in the same state.
 */
class WorkOutbox extends Command
{
    protected $signature = 'outbox:work {--once : run a single pass and exit} {--batch=200} {--sleep=1}';

    protected $description = 'Copy pending outbox rows into Redis';

    public function handle(AlertCache $cache): int
    {
        if (config('alerts.outbox_transport') === 'kafka') {
            $this->info('Redis outbox worker is disabled; Kafka bridge owns the outbox.');

            return self::SUCCESS;
        }

        $once = (bool) $this->option('once');
        $batch = (int) $this->option('batch');
        $sleep = (int) $this->option('sleep');

        do {
            $failedId = null;
            try {
                $processed = $this->pass($cache, $batch, $failedId);
                Redis::hset('outbox:worker', 'last_seen_at', (string) now()->getTimestampMs());
                Redis::hset('outbox:worker', 'last_success_at', (string) now()->getTimestampMs());
                if ($processed > 0) {
                    Redis::hincrby('outbox:worker', 'processed_total', $processed);
                }
                Redis::lpush('outbox:history', json_encode([
                    'ts' => now()->getTimestampMs(),
                    'processed_total' => (int) (Redis::hget('outbox:worker', 'processed_total') ?: 0),
                    'pending' => DB::table('outbox')->whereNull('processed_at')->count(),
                ], JSON_THROW_ON_ERROR));
                Redis::ltrim('outbox:history', 0, 359);
            } catch (\Throwable $e) {
                $this->error('outbox pass failed, will retry: '.$e->getMessage());
                try {
                    $now = (string) now()->getTimestampMs();
                    Redis::hset('outbox:worker', 'last_seen_at', $now);
                    Redis::hset('outbox:worker', 'last_error', $e->getMessage());
                } catch (\Throwable $redisError) {
                    $this->error('outbox worker heartbeat failed: '.$redisError->getMessage());
                }
                if ($failedId !== null) {
                    try {
                        DB::table('outbox')->where('id', $failedId)->update([
                            'attempts' => DB::raw('attempts + 1'),
                            'last_error' => mb_substr($e->getMessage(), 0, 4000),
                        ]);
                    } catch (\Throwable $databaseError) {
                        $this->error('could not record outbox failure: '.$databaseError->getMessage());
                    }
                }
                if ($once) {
                    return self::FAILURE;
                }
                sleep($sleep);
                continue;
            }

            if ($once) {
                $this->info("processed {$processed} outbox rows");

                return self::SUCCESS;
            }

            if ($processed === 0) {
                sleep($sleep);
            }
        } while (true);
    }

    private function pass(AlertCache $cache, int $batch, ?int &$failedId): int
    {
        return DB::transaction(function () use ($cache, $batch, &$failedId) {
            $rows = DB::select(
                'select id, payload from outbox where processed_at is null order by id limit ? for update skip locked',
                [$batch]
            );

            foreach ($rows as $row) {
                try {
                    $payload = json_decode($row->payload, true);

                    if (($payload['op'] ?? 'add') === 'add') {
                        $cache->addPayload($payload);
                    }

                    DB::update('update outbox set processed_at = now(), attempts = attempts + 1, last_error = null where id = ?', [$row->id]);
                } catch (\Throwable $e) {
                    $failedId = (int) $row->id;
                    throw $e;
                }
            }

            return count($rows);
        });
    }
}
