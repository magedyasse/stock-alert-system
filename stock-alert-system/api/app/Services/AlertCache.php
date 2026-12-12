<?php

namespace App\Services;

use App\Models\Alert;
use Illuminate\Support\Facades\Redis;

/**
 * The only place that knows how alerts are laid out in Redis.
 *
 * zset layout:  alerts:zset:{SYMBOL}:above  ->  score = target price, member = alert JSON
 *               alerts:zset:{SYMBOL}:below  ->  same, for "notify me when it drops to X"
 * hash layout:  alerts:hash:{SYMBOL}        ->  field = alert id, value = alert JSON
 */
class AlertCache
{
    private string $prefix;

    private string $store;

    public function __construct()
    {
        $this->prefix = (string) config('alerts.prefix');
        $this->store = (string) config('alerts.store');
    }

    public function store(): string
    {
        return $this->store;
    }

    public function add(Alert $alert): void
    {
        $this->addPayload([
            'id' => (int) $alert->id,
            'user_id' => (int) $alert->user_id,
            'symbol' => $alert->symbol,
            'target_price' => (float) $alert->target_price,
            'direction' => $alert->direction,
        ]);
    }

    /**
     * @param  array<int, array<string, mixed>>  $alerts
     */
    public function addMany(array $alerts): void
    {
        if ($alerts === []) {
            return;
        }

        Redis::pipeline(function ($pipe) use ($alerts) {
            foreach ($alerts as $alert) {
                $alert['target_price'] = (float) $alert['target_price'];
                $json = json_encode($alert, JSON_THROW_ON_ERROR);

                if ($this->store === 'hash') {
                    $pipe->hset($this->hashKey($alert['symbol']), (string) $alert['id'], $json);
                } else {
                    $pipe->zadd($this->zsetKey($alert['symbol'], $alert['direction']), $alert['target_price'], $json);
                }
            }
        });
    }

    /**
     * @param  array<string, mixed>  $alert
     */
    public function addPayload(array $alert): void
    {
        // Outbox rows carry the operation; Redis only needs the alert itself.
        unset($alert['op']);

        $this->addMany([$alert]);
    }

    public function hashKey(string $symbol): string
    {
        return "{$this->prefix}:hash:{$symbol}";
    }

    public function zsetKey(string $symbol, string $direction): string
    {
        return "{$this->prefix}:zset:{$symbol}:{$direction}";
    }
}
