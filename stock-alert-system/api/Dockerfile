FROM composer:2 AS composer_bin

FROM php:8.3-cli-alpine

RUN apk add --no-cache postgresql-dev libzip-dev $PHPIZE_DEPS \
    && docker-php-ext-install pdo_pgsql pcntl zip \
    && pecl install redis \
    && docker-php-ext-enable redis \
    && apk del $PHPIZE_DEPS

COPY --from=composer_bin /usr/bin/composer /usr/bin/composer

WORKDIR /var/www

COPY . .

RUN mkdir -p storage/framework/cache/data storage/framework/sessions storage/framework/views storage/logs bootstrap/cache

RUN composer install --no-dev --prefer-dist --no-interaction --no-progress

EXPOSE 8000

# php artisan serve is the same thing, but the built-in server directly is
# one process fewer and easier to read in `docker compose logs`.
CMD ["php", "-S", "0.0.0.0:8000", "-t", "public", "public/index.php"]
