<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

class Notification extends Model
{
    protected $table = 'notifications';

    public $timestamps = false;

    protected $guarded = ['id'];

    protected $casts = [
        'target_price' => 'float',
        'price' => 'float',
        'created_at' => 'datetime',
    ];
}
