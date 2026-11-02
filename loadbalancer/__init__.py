"""Load-balancing layer for the Shopify bot.

Telegram allows exactly one consumer per bot token.  The `lb` package replaces
the single long-polling process with a webhook ingress, per-user sticky shards
in Redis and a set of aiogram workers that call the existing Dispatcher
directly.  `engine_pool` balances checkout requests over the 16 remote Shopify
engines independently of the Telegram transport.
"""
