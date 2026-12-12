<?php

use App\Http\Controllers\AlertController;
use App\Http\Controllers\DashboardController;
use App\Http\Controllers\HealthController;
use Illuminate\Support\Facades\Route;

Route::get('/health', [HealthController::class, 'show']);
Route::get('/dashboard', [DashboardController::class, 'show']);

Route::post('/alerts', [AlertController::class, 'store']);
Route::get('/alerts', [AlertController::class, 'index']);
Route::get('/alerts/{id}', [AlertController::class, 'show'])->whereNumber('id');

Route::get('/notifications', [AlertController::class, 'notifications']);
