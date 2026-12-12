<?php

namespace App\Http\Controllers;

use Illuminate\Http\JsonResponse;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;

class HealthController extends Controller
{
    /**
     * GET /api/health - what the API can reach right now.
     */
    public function show(): JsonResponse
    {
        $db = true;
        $redis = true;

        try {
            DB::select('select 1');
        } catch (\Throwable $e) {
            $db = false;
        }

        try {
            Redis::ping();
        } catch (\Throwable $e) {
            $redis = false;
        }

        return response()->json([
            'db' => $db,
            'redis' => $redis,
            'alert_mode' => config('alerts.mode'),
            'alert_store' => config('alerts.store'),
            'pending_outbox' => $db
                ? (int) DB::table('outbox')->whereNull('processed_at')->count()
                : null,
        ]);
    }
}
