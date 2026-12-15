# Constants shared by the cleaning rules: the unified event vocabulary, valid order statuses and channels, the dedupe payload.
EVENT_TYPE_MAP = {  # one event vocabulary for both platforms (F-01); anything else is quarantined
    "legacy": {"page_view": "view", "search": "search", "cart_add": "cart_add",  # legacy export event names -> unified names
               "wishlist": "wishlist", "purchase": "purchase"},  # second half of the legacy mapping
    "platform": {"view": "view", "search": "search", "add_to_cart": "cart_add",  # platform export event names -> unified names
                 "wishlist": "wishlist", "purchase": "purchase"},  # second half of the platform mapping
}  # end of the event-name mapping per contract version
ORDER_STATUSES = ("delivered", "cancelled", "returned", "pending")  # order line statuses accepted as valid
CHANNELS = ("web", "app", "whatsapp")  # sales channels accepted as valid
_EVENT_PAYLOAD = ("event_ts", "event_type", "session_id", "customer_id", "product_id",  # event columns hashed to compare duplicate copies
                  "price_ghs", "device", "city", "referrer", "order_id")  # rest of the payload columns (everything but id and lineage)
