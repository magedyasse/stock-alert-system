<?php

namespace App\Http\Controllers;

use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use Throwable;

class DashboardController extends Controller
{
    public function show(Request $request): JsonResponse
    {
        $filters = $request->validate([
            'page' => ['sometimes', 'integer', 'min:1'],
            'per_page' => ['sometimes', 'integer', 'min:5', 'max:50'],
            'symbol' => ['sometimes', 'string', 'max:16'],
            'status' => ['sometimes', 'in:all,active,triggered,delivered,pending,failed'],
            'direction' => ['sometimes', 'in:all,above,below'],
            'user_id' => ['sometimes', 'integer', 'min:1'],
        ]);
        $startedAt = microtime(true);
        $checkedAt = now();
        $database = ['status' => 'down', 'response_ms' => null, 'error' => null];
        $redisService = ['status' => 'down', 'response_ms' => null, 'error' => null];
        $databaseAvailable = false;
        $redisAvailable = false;

        try {
            $probeStartedAt = microtime(true);
            DB::select('select 1');
            $database = [
                'status' => 'healthy',
                'response_ms' => $this->elapsedMs($probeStartedAt),
                'error' => null,
            ];
            $databaseAvailable = true;
        } catch (Throwable $error) {
            $database['error'] = $error->getMessage();
        }

        try {
            $probeStartedAt = microtime(true);
            Redis::ping();
            $redisService = [
                'status' => 'healthy',
                'response_ms' => $this->elapsedMs($probeStartedAt),
                'error' => null,
            ];
            $redisAvailable = true;
        } catch (Throwable $error) {
            $redisService['error'] = $error->getMessage();
        }

        $simulatorStats = $redisAvailable ? $this->hash('simulator:stats') : [];
        $outboxWorkerStats = $redisAvailable ? $this->hash('outbox:worker') : [];
        $notificationServiceStats = $redisAvailable ? $this->hash('notification:service') : [];
        $kafkaStats = $redisAvailable ? $this->hash('kafka:stats') : [];
        $engineStats = [];
        $engineHistories = [];
        $engineIds = [];

        if ($redisAvailable) {
            try {
                $engineIds = Redis::smembers('engine:workers') ?: [];
            } catch (Throwable) {
                $engineIds = [];
            }

            if ($engineIds === []) {
                $legacy = $this->hash('engine:stats');
                if ($legacy !== []) {
                    $engineIds[] = (string) ($legacy['consumer'] ?? 'engine');
                    $engineStats[$engineIds[0]] = $legacy;
                    $engineHistories[$engineIds[0]] = $this->list('engine:history:'.$engineIds[0]);
                }
            } else {
                foreach ($engineIds as $engineId) {
                    $engineStats[$engineId] = $this->hash('engine:stats:'.$engineId);
                    $engineHistories[$engineId] = $this->list('engine:history:'.$engineId);
                }
            }
        }

        $nowMs = (int) ($checkedAt->valueOf());
        $simulatorHealth = $this->heartbeatStatus($simulatorStats['updated_at'] ?? null, $nowMs);
        $workerHealth = $this->heartbeatStatus($outboxWorkerStats['last_seen_at'] ?? null, $nowMs);
        $notificationHealth = $this->heartbeatStatus($notificationServiceStats['updated_at'] ?? null, $nowMs);
        $kafkaHealth = $this->heartbeatStatus($kafkaStats['updated_at'] ?? null, $nowMs);
        $activeEngines = array_filter($engineStats, fn (array $stats) =>
            $this->heartbeatStatus($stats['updated_at'] ?? null, $nowMs)['status'] === 'healthy'
        );
        $engineHealth = count($activeEngines) > 0
            ? ['status' => 'healthy', 'response_ms' => null, 'error' => null]
            : ($engineStats !== []
                ? ['status' => 'down', 'response_ms' => null, 'error' => null]
                : ['status' => 'unavailable', 'response_ms' => null, 'error' => null]);

        $streamDriver = (string) config('alerts.stream_driver', env('STREAM_DRIVER', 'redis'));
        $outboxTransport = (string) config('alerts.outbox_transport', 'redis');
        $kafkaEnabled = $streamDriver === 'kafka' || $outboxTransport === 'kafka';
        $notificationMode = $streamDriver === 'kafka' ? 'kafka-service' : 'matching-engine-mock';
        $services = [
            'api' => ['status' => 'healthy', 'response_ms' => null, 'last_check' => $checkedAt->toISOString(), 'details' => 'Dashboard API responded'],
            'postgres' => $this->service($database, $checkedAt, 'Direct SQL probe'),
            'redis' => $this->service($redisService, $checkedAt, 'Direct PING probe'),
            'simulator' => $this->service($simulatorHealth, $checkedAt, $simulatorStats['driver'] ?? null),
            'matching_engine' => $this->service($engineHealth, $checkedAt, count($activeEngines).' active worker(s)'),
            'outbox_worker' => $outboxTransport === 'kafka'
                ? $this->service($workerHealth, $checkedAt, 'Kafka outbox bridge heartbeat')
                : $this->service($workerHealth, $checkedAt, 'Redis outbox worker heartbeat'),
            'notification_service' => $streamDriver === 'kafka'
                ? $this->service($notificationHealth, $checkedAt, 'Kafka notification consumer heartbeat')
                : ['status' => 'disabled', 'response_ms' => null, 'last_check' => $checkedAt->toISOString(), 'details' => 'Simulated delivery is written by the matching engine'],
            'kafka' => $kafkaEnabled
                ? $this->service($kafkaHealth, $checkedAt, $kafkaStats['group_state'] ?? 'Kafka health monitor')
                : ['status' => 'disabled', 'response_ms' => null, 'last_check' => $checkedAt->toISOString(), 'details' => 'Kafka is not enabled'],
        ];
        if ($database['error']) {
            $services['postgres']['error'] = $database['error'];
        }
        if ($redisService['error']) {
            $services['redis']['error'] = $redisService['error'];
        }

        $alertsSummary = $databaseAvailable
            ? DB::table('alerts')
                ->selectRaw("count(*) as total, count(*) filter (where status = 'active') as active, count(*) filter (where status = 'triggered') as triggered")
                ->first()
            : null;
        $outboxSummary = $databaseAvailable
            ? DB::table('outbox')
                ->selectRaw("count(*) as total, count(*) filter (where processed_at is null) as pending, count(*) filter (where processed_at is not null) as processed, count(*) filter (where last_error is not null) as failed, coalesce(sum(greatest(attempts - 1, 0)), 0) as retries, min(created_at) filter (where processed_at is null) as oldest_pending")
                ->first()
            : null;
        $notificationSummary = $databaseAvailable
            ? DB::table('notifications')
                ->selectRaw("count(*) as total, avg(latency_ms) as avg_latency_ms, percentile_cont(0.95) within group (order by latency_ms) as p95_latency_ms")
                ->where('created_at', '>=', $checkedAt->copy()->subDay())
                ->first()
            : null;
        $notificationsLastMinute = $databaseAvailable
            ? DB::table('notifications')->where('created_at', '>=', $checkedAt->copy()->subMinute())->count()
            : null;

        $alertsQuery = DB::table('alerts')->orderByDesc('id');
        if (! empty($filters['symbol'])) {
            $alertsQuery->where('symbol', 'like', strtoupper($filters['symbol']).'%');
        }
        if (! empty($filters['status']) && in_array($filters['status'], ['active', 'triggered'], true)) {
            $alertsQuery->where('status', $filters['status']);
        }
        if (! empty($filters['direction']) && $filters['direction'] !== 'all') {
            $alertsQuery->where('direction', $filters['direction']);
        }
        if (! empty($filters['user_id'])) {
            $alertsQuery->where('user_id', $filters['user_id']);
        }
        $perPage = (int) ($filters['per_page'] ?? 10);
        $alerts = $databaseAvailable
            ? $alertsQuery->paginate($perPage, ['id', 'user_id', 'symbol', 'target_price', 'direction', 'status', 'created_at', 'triggered_at'], 'page', (int) ($filters['page'] ?? 1))
            : null;

        $notificationQuery = DB::table('notifications')->orderByDesc('id');
        if (! empty($filters['user_id'])) {
            $notificationQuery->where('user_id', $filters['user_id']);
        }
        if (! empty($filters['symbol'])) {
            $notificationQuery->where('symbol', 'like', strtoupper($filters['symbol']).'%');
        }
        $notifications = $databaseAvailable
            ? $notificationQuery->paginate($perPage, ['id', 'alert_id', 'user_id', 'symbol', 'direction', 'target_price', 'price', 'latency_ms', 'created_at'], 'notification_page', 1)
            : null;

        $outboxRows = $databaseAvailable
            ? DB::table('outbox')->orderByDesc('id')->limit(10)->get(['id', 'alert_id', 'created_at', 'processed_at', 'attempts', 'last_error'])
            : collect();
        $notificationRows = $notifications?->items() ?? [];
        $engineValues = array_values($engineStats);
        $history = $this->mergeEngineHistory($engineHistories);
        $simulatorHistory = $redisAvailable ? array_reverse($this->list('simulator:history')) : [];
        $recentPrices = $redisAvailable ? $this->list('simulator:recent') : [];

        $engineTotals = [
            'prices' => $this->sum($engineValues, 'prices'),
            'comparisons' => $this->sum($engineValues, 'comparisons'),
            'notifications' => $this->sum($engineValues, 'notifications'),
            'duplicates' => $this->sum($engineValues, 'duplicates'),
            'failed' => $this->sum($engineValues, 'failed'),
            'processing_ms_total' => $this->sum($engineValues, 'processing_ms_total'),
        ];
        $engineFailures = $engineStats !== [] ? $engineTotals['failed'] : null;
        $notificationFailures = $streamDriver === 'kafka' && is_numeric($notificationServiceStats['failed'] ?? null)
            ? (int) $notificationServiceStats['failed']
            : null;
        $failedAttempts = $engineFailures !== null || $notificationFailures !== null
            ? ($engineFailures ?? 0) + ($notificationFailures ?? 0)
            : null;
        $priceRate = $this->rate($simulatorHistory, 'incoming');
        $engineRate = $this->rate($history, 'prices');
        $matchingRate = $this->rate($history, 'comparisons');
        $notificationRate = $this->rate($history, 'notifications');
        $triggerRate = $this->rate($history, 'notifications');
        $oldestPendingSeconds = $outboxSummary?->oldest_pending
            ? max(0, $checkedAt->diffInSeconds($outboxSummary->oldest_pending))
            : 0;
        $p95Latency = $notificationSummary?->p95_latency_ms !== null
            ? round((float) $notificationSummary->p95_latency_ms, 1)
            : null;
        $latencyStatus = $p95Latency === null ? 'unavailable' : ($p95Latency < 500 ? 'healthy' : ($p95Latency < 1000 ? 'degraded' : 'down'));
        $alertsPerMinute = $databaseAvailable ? $this->alertHistory() : [];
        $notificationLatencyHistory = $databaseAvailable ? $this->notificationLatencyHistory() : [];

        return response()->json([
            'generated_at' => $checkedAt->toISOString(),
            'refresh_interval_ms' => 5000,
            'services' => $services,
            'targets' => [
                'supported_stocks' => 5000,
                'target_users' => 5000000,
                'price_throughput_per_second' => 5000,
                'alert_latency_ms' => 1000,
            ],
            'metrics' => [
                'prices' => [
                    'driver' => $simulatorStats['driver'] ?? null,
                    'incoming_total' => $this->number($simulatorStats['incoming'] ?? null),
                    'processed_total' => $engineStats !== [] ? $engineTotals['prices'] : null,
                    'failed_total' => $this->number($simulatorStats['failed'] ?? null),
                    'incoming_per_second' => $priceRate,
                    'processed_per_second' => $engineRate,
                    'tracked_symbols' => $this->number($simulatorStats['tracked_symbols'] ?? null),
                    'last_update' => $this->date($simulatorStats['last_price_ts'] ?? null),
                    'recent' => $recentPrices,
                ],
                'matching' => [
                    'active_workers' => $redisAvailable ? count($activeEngines) : null,
                    'processed_prices' => $engineStats !== [] ? $engineTotals['prices'] : null,
                    'matching_operations' => $engineStats !== [] ? $engineTotals['comparisons'] : null,
                    'matching_operations_per_second' => $matchingRate,
                    'triggered_alerts_per_second' => $triggerRate,
                    'average_processing_ms' => $engineStats !== [] && $engineTotals['prices'] > 0
                        ? round($engineTotals['processing_ms_total'] / $engineTotals['prices'], 2)
                        : null,
                    'failed_operations' => $engineFailures,
                    'duplicates_prevented' => $engineStats !== [] ? $engineTotals['duplicates'] : null,
                    'queue_size' => $kafkaEnabled
                        ? $this->number($kafkaStats['consumer_lag'] ?? null)
                        : $this->streamQueueSize($redisAvailable),
                ],
                'alerts' => [
                    'total' => $this->number($alertsSummary->total ?? null),
                    'active' => $this->number($alertsSummary->active ?? null),
                    'triggered' => $this->number($alertsSummary->triggered ?? null),
                    'page' => $alerts ? $this->paginated($alerts) : null,
                ],
                'outbox' => [
                    'total' => $this->number($outboxSummary->total ?? null),
                    'pending' => $this->number($outboxSummary->pending ?? null),
                    'processed' => $this->number($outboxSummary->processed ?? null),
                    'failed' => $this->number($outboxSummary->failed ?? null),
                    'retry_count' => $this->number($outboxSummary->retries ?? null),
                    'oldest_pending_age_seconds' => $outboxSummary ? $oldestPendingSeconds : null,
                    'processed_per_second' => $this->rate(array_reverse($this->list('outbox:history')), 'processed_total'),
                    'last_success_at' => $this->date($outboxWorkerStats['last_success_at'] ?? null),
                    'recent' => $outboxRows,
                    'last_error' => $outboxWorkerStats['last_error'] ?? null,
                ],
                'notifications' => [
                    'total' => $this->number($notificationSummary->total ?? null),
                    'delivered' => $this->number($notificationSummary->total ?? null),
                    'pending' => null,
                    'failed' => $streamDriver === 'kafka' ? $this->number($notificationServiceStats['failed'] ?? null) : null,
                    'success_rate' => $notificationSummary && (int) $notificationSummary->total > 0
                        ? 100
                        : null,
                    'average_latency_ms' => $notificationSummary && (int) $notificationSummary->total > 0
                        ? round((float) $notificationSummary->avg_latency_ms, 1)
                        : null,
                    'p95_latency_ms' => $p95Latency,
                    'latency_status' => $latencyStatus,
                    'mode' => $notificationMode,
                    'delivery_label' => $streamDriver === 'kafka' ? 'simulated database delivery' : 'matching-engine mock sender',
                    'per_second' => $notificationRate,
                    'delivered_per_second' => $notificationsLastMinute !== null ? round($notificationsLastMinute / 60, 2) : null,
                    'recent' => $notificationRows,
                ],
                'reliability' => [
                    'duplicate_events_detected' => $engineStats !== [] ? $engineTotals['duplicates'] : null,
                    'duplicate_events_prevented' => $engineStats !== [] ? $engineTotals['duplicates'] : null,
                    'failed_processing_attempts' => $failedAttempts,
                    'retry_events' => $this->number($outboxSummary->retries ?? null),
                    'notification_failures' => $streamDriver === 'kafka' ? $this->number($notificationServiceStats['failed'] ?? null) : null,
                    'uptime_seconds' => $this->uptime($engineValues, $nowMs),
                    'recovery_status' => $services['matching_engine']['status'],
                    'kafka_lag' => $kafkaEnabled ? $this->number($kafkaStats['consumer_lag'] ?? null) : null,
                    'dead_letter_messages' => $kafkaEnabled ? $this->number($kafkaStats['dead_letter_messages'] ?? null) : null,
                ],
                'kafka' => $kafkaEnabled ? [
                    'partitions' => $this->number($kafkaStats['partitions'] ?? null),
                    'consumers' => $this->number($kafkaStats['active_consumers'] ?? null),
                    'group' => $kafkaStats['group'] ?? 'unknown',
                    'lag' => $this->number($kafkaStats['consumer_lag'] ?? null),
                ] : null,
                'optimization' => [
                    'source' => 'Project brief reference values; not measured by this dashboard.',
                    'before' => ['delay_ms' => 18000, 'cpu_percent' => 99],
                    'after' => ['delay_ms' => 31, 'cpu_percent' => 50],
                ],
                'charts' => [
                    'price_stream' => $this->chartPoints($simulatorHistory, 'incoming', $history, 'prices'),
                    'matching_throughput' => $this->ratePoints($history, 'comparisons'),
                    'notifications' => $notificationLatencyHistory,
                    'alerts' => $alertsPerMinute,
                    'outbox' => $this->chartPoints(array_reverse($this->list('outbox:history')), 'pending'),
                    'latency' => $notificationLatencyHistory,
                ],
            ],
            'filters' => [
                'symbol' => $filters['symbol'] ?? '',
                'status' => $filters['status'] ?? 'all',
                'direction' => $filters['direction'] ?? 'all',
                'user_id' => $filters['user_id'] ?? null,
            ],
            'api_response_ms' => $this->elapsedMs($startedAt),
        ]);
    }

    private function hash(string $key): array
    {
        try {
            return Redis::hgetall($key) ?: [];
        } catch (Throwable) {
            return [];
        }
    }

    private function list(string $key): array
    {
        try {
            return array_values(array_filter(array_map(
                static fn ($value) => json_decode($value, true),
                Redis::lrange($key, 0, 59) ?: []
            ), 'is_array'));
        } catch (Throwable) {
            return [];
        }
    }

    private function service(array $health, $checkedAt, ?string $details): array
    {
        return [
            'status' => $health['status'],
            'response_ms' => $health['response_ms'] ?? null,
            'last_check' => $checkedAt->toISOString(),
            'details' => $details,
            'error' => $health['error'] ?? null,
        ];
    }

    private function heartbeatStatus(mixed $timestamp, int $nowMs): array
    {
        if (! is_numeric($timestamp) || (int) $timestamp < 1) {
            return ['status' => 'unavailable', 'response_ms' => null, 'error' => null];
        }
        $age = max(0, $nowMs - (int) $timestamp);

        return [
            'status' => $age <= 10000 ? 'healthy' : ($age <= 30000 ? 'degraded' : 'down'),
            'response_ms' => null,
            'error' => $age > 30000 ? "Heartbeat is stale ({$age} ms old)" : null,
        ];
    }

    private function elapsedMs(float $startedAt): float
    {
        return round((microtime(true) - $startedAt) * 1000, 2);
    }

    private function number(mixed $value): int|float|null
    {
        if (! is_numeric($value)) {
            return null;
        }

        return str_contains((string) $value, '.') ? (float) $value : (int) $value;
    }

    private function date(mixed $timestamp): ?string
    {
        return is_numeric($timestamp) && (int) $timestamp > 0
            ? date(DATE_ATOM, (int) floor((int) $timestamp / 1000))
            : null;
    }

    private function sum(array $rows, string $key): int
    {
        return array_sum(array_map(static fn (array $row) => (int) ($row[$key] ?? 0), $rows));
    }

    private function mergeEngineHistory(array $histories): array
    {
        $merged = [];
        foreach ($histories as $history) {
            foreach ($history as $point) {
                $bucket = (int) floor(((int) ($point['ts'] ?? 0)) / 1000);
                if ($bucket < 1) {
                    continue;
                }
                if (! isset($merged[$bucket])) {
                    $merged[$bucket] = ['ts' => $bucket * 1000, 'prices' => 0, 'comparisons' => 0, 'notifications' => 0, 'duplicates' => 0, 'failed' => 0, 'processing_ms_total' => 0];
                }
                foreach (['prices', 'comparisons', 'notifications', 'duplicates', 'failed', 'processing_ms_total'] as $key) {
                    $merged[$bucket][$key] += (int) ($point[$key] ?? 0);
                }
            }
        }
        ksort($merged);

        return array_values($merged);
    }

    private function rate(array $points, string $key): ?float
    {
        if (count($points) < 2) {
            return null;
        }
        $oldest = $points[0];
        $newest = $points[array_key_last($points)];
        $seconds = ((int) ($newest['ts'] ?? 0) - (int) ($oldest['ts'] ?? 0)) / 1000;
        $delta = (int) ($newest[$key] ?? 0) - (int) ($oldest[$key] ?? 0);

        return $seconds > 0 && $delta >= 0 ? round($delta / $seconds, 1) : null;
    }

    private function chartPoints(array $points, string $key, ?array $second = null, ?string $secondKey = null): array
    {
        $secondByBucket = [];
        foreach ($second ?? [] as $item) {
            $bucket = (int) floor(((int) ($item['ts'] ?? 0) + 500) / 1000);
            $secondByBucket[$bucket] = $item[$secondKey] ?? null;
        }

        return array_map(static function (array $point) use ($key, $secondByBucket, $secondKey) {
            $item = ['ts' => $point['ts'] ?? null, 'value' => $point[$key] ?? null];
            if ($secondKey !== null) {
                $bucket = (int) floor(((int) ($point['ts'] ?? 0) + 500) / 1000);
                $item['processed'] = $secondByBucket[$bucket] ?? null;
            }
            return $item;
        }, $points);
    }

    private function ratePoints(array $points, string $key): array
    {
        $rates = [];
        for ($index = 1, $count = count($points); $index < $count; $index++) {
            $previous = $points[$index - 1];
            $current = $points[$index];
            $seconds = ((int) ($current['ts'] ?? 0) - (int) ($previous['ts'] ?? 0)) / 1000;
            $delta = (int) ($current[$key] ?? 0) - (int) ($previous[$key] ?? 0);
            if ($seconds > 0 && $delta >= 0) {
                $rates[] = ['ts' => $current['ts'], 'value' => round($delta / $seconds, 1)];
            }
        }

        return $rates;
    }

    private function uptime(array $engineValues, int $nowMs): ?int
    {
        $startedAt = array_filter(array_map(static fn (array $row) => (int) ($row['started_at'] ?? 0), $engineValues));
        if ($startedAt === []) {
            return null;
        }
        return max(0, (int) floor(($nowMs - min($startedAt)) / 1000));
    }

    private function streamQueueSize(bool $redisAvailable): ?int
    {
        if (! $redisAvailable) {
            return null;
        }
        try {
            $pending = Redis::command('xpending', ['prices', 'engine']);
            return is_array($pending) ? (int) ($pending[0] ?? 0) : null;
        } catch (Throwable) {
            return null;
        }
    }

    private function paginated($pagination): array
    {
        return [
            'data' => $pagination->items(),
            'current_page' => $pagination->currentPage(),
            'last_page' => $pagination->lastPage(),
            'per_page' => $pagination->perPage(),
            'total' => $pagination->total(),
        ];
    }

    private function alertHistory(): array
    {
        return DB::table(DB::raw("(
                select date_trunc('minute', created_at) as bucket, count(*) as created, 0 as triggered
                from alerts where created_at >= ? group by 1
                union all
                select date_trunc('minute', triggered_at) as bucket, 0 as created, count(*) as triggered
                from alerts where triggered_at >= ? group by 1
            ) as alert_events"))
            ->selectRaw('bucket as ts, sum(created) as created, sum(triggered) as triggered')
            ->addBinding([now()->subHours(6), now()->subHours(6)], 'from')
            ->groupBy('bucket')
            ->orderBy('bucket')
            ->get()
            ->map(static fn ($row) => [
                'ts' => $row->ts,
                'created' => (int) $row->created,
                'triggered' => (int) $row->triggered,
            ])
            ->all();
    }

    private function notificationLatencyHistory(): array
    {
        return DB::table('notifications')
            ->selectRaw("date_trunc('minute', created_at) as ts, avg(latency_ms) as average_ms, percentile_cont(0.95) within group (order by latency_ms) as p95_ms")
            ->where('created_at', '>=', now()->subHours(6))
            ->groupByRaw("date_trunc('minute', created_at)")
            ->orderBy('ts')
            ->get()
            ->map(static fn ($row) => [
                'ts' => $row->ts,
                'average_ms' => round((float) $row->average_ms, 1),
                'p95_ms' => round((float) $row->p95_ms, 1),
            ])
            ->all();
    }
}
