<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('notifications', function (Blueprint $table) {
            $table->id();
            // One notification per alert, enforced by the database as a second
            // guard behind the conditional UPDATE in the engine.
            $table->unsignedBigInteger('alert_id')->unique();
            $table->unsignedBigInteger('user_id');
            $table->string('symbol', 16);
            $table->string('direction', 5);
            $table->decimal('target_price', 14, 4);
            $table->decimal('price', 14, 4);
            $table->unsignedInteger('latency_ms');
            $table->timestampTz('created_at')->useCurrent();

            $table->index(['user_id', 'created_at']);
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('notifications');
    }
};
