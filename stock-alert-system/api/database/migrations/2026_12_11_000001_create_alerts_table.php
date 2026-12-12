<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('alerts', function (Blueprint $table) {
            $table->id();
            $table->unsignedBigInteger('user_id');
            $table->string('symbol', 16);
            $table->decimal('target_price', 14, 4);
            $table->string('direction', 5);
            $table->string('status', 10)->default('active');
            $table->timestampTz('created_at')->useCurrent();
            $table->timestampTz('triggered_at')->nullable();

            // The engine looks alerts up by symbol; the warm-up job by status.
            $table->index(['symbol', 'status']);
            $table->index('status');
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('alerts');
    }
};
