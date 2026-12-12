<?php

namespace App\Console\Commands;

use App\Models\Alert;
use App\Services\AlertCache;
use Illuminate\Console\Command;

/**
 * R3 warm-up: copy every active alert from Postgres into Redis.
 * Run once after a Redis restart, or whenever Redis was flushed.
 */
class WarmupAlerts extends Command
{
    protected $signature = 'alerts:warmup {--chunk=1000}';

    protected $description = 'Load all active alerts from Postgres into Redis';

    public function handle(AlertCache $cache): int
    {
        $count = 0;

        Alert::query()
            ->where('status', 'active')
            ->select(['id', 'user_id', 'symbol', 'target_price', 'direction'])
            ->chunkById((int) $this->option('chunk'), function ($alerts) use ($cache, &$count) {
                $rows = $alerts->map(fn ($alert) => [
                    'id' => (int) $alert->id,
                    'user_id' => (int) $alert->user_id,
                    'symbol' => $alert->symbol,
                    'target_price' => (float) $alert->target_price,
                    'direction' => $alert->direction,
                ])->all();

                $cache->addMany($rows);
                $count += count($rows);
            });

        $this->info("warmed {$count} active alerts into redis (store={$cache->store()})");

        return self::SUCCESS;
    }
}
