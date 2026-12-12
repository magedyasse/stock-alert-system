<?php

namespace App\Http\Controllers;

use App\Models\Alert;
use App\Models\Notification;
use App\Models\OutboxMessage;
use App\Services\AlertCache;
use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;

class AlertController extends Controller
{
    public function __construct(private AlertCache $cache) {}

    /**
     * POST /api/alerts
     */
    public function store(Request $request): JsonResponse
    {
        $data = $request->validate([
            'user_id' => ['required', 'integer', 'min:1'],
            'symbol' => ['required', 'string', 'max:16', 'regex:/^[A-Za-z0-9.\-]+$/'],
            'target_price' => ['required', 'numeric', 'gt:0'],
            'direction' => ['required', 'in:above,below'],
        ]);

        $data['symbol'] = strtoupper($data['symbol']);

        return config('alerts.mode') === 'naive'
            ? $this->storeNaive($data)
            : $this->storeWithOutbox($data);
    }

    /**
     * T1 naive path: Postgres first, then Redis, in two separate commits.
     * If Redis is down the alert is already stored but the client gets a 500,
     * so the retry inserts a second alert.
     */
    private function storeNaive(array $data): JsonResponse
    {
        $alert = Alert::create($data + ['status' => 'active']);

        $this->cache->add($alert);

        return response()->json([
            'id' => (int) $alert->id,
            'status' => 'active',
            'mode' => 'naive',
        ], 201);
    }

    /**
     * T1 fix: one transaction writes the alert and the outbox row. Redis is not
     * touched here, so the response no longer depends on Redis being up.
     */
    private function storeWithOutbox(array $data): JsonResponse
    {
        $alert = DB::transaction(function () use ($data) {
            $alert = Alert::create($data + ['status' => 'active']);

            OutboxMessage::create([
                'alert_id' => $alert->id,
                'payload' => [
                    'op' => 'add',
                    'id' => (int) $alert->id,
                    'user_id' => (int) $alert->user_id,
                    'symbol' => $alert->symbol,
                    'target_price' => (float) $alert->target_price,
                    'direction' => $alert->direction,
                ],
            ]);

            return $alert;
        });

        return response()->json([
            'id' => (int) $alert->id,
            'status' => 'active',
            'mode' => 'outbox',
        ], 201);
    }

    /**
     * GET /api/alerts?symbol=AAPL&status=active&limit=50
     */
    public function index(Request $request): JsonResponse
    {
        $query = Alert::query()->orderByDesc('id');

        if ($symbol = $request->query('symbol')) {
            $query->where('symbol', strtoupper((string) $symbol));
        }

        if ($status = $request->query('status')) {
            $query->where('status', (string) $status);
        }

        $limit = min((int) $request->query('limit', 50), 500);

        return response()->json(['data' => $query->limit($limit)->get()]);
    }

    /**
     * GET /api/alerts/{id}
     */
    public function show(int $id): JsonResponse
    {
        $alert = Alert::find($id);

        if (! $alert) {
            return response()->json(['error' => 'not found'], 404);
        }

        return response()->json(['data' => $alert]);
    }

    /**
     * GET /api/notifications?user_id=7&limit=50
     */
    public function notifications(Request $request): JsonResponse
    {
        $query = Notification::query()->orderByDesc('id');

        if ($userId = $request->query('user_id')) {
            $query->where('user_id', (int) $userId);
        }

        $limit = min((int) $request->query('limit', 50), 500);

        return response()->json(['data' => $query->limit($limit)->get()]);
    }
}
