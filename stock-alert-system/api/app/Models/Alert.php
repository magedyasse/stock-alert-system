<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

class Alert extends Model
{
    protected $table = 'alerts';

    public $timestamps = false;

    protected $guarded = ['id'];

    protected $casts = [
        'target_price' => 'float',
        'created_at' => 'datetime',
        'triggered_at' => 'datetime',
    ];
}
