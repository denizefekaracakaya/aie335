"""Lab 04 - the T of the streaming ETL: change one user session, and choose its stream."""
from datetime import datetime, timezone         # the processing time, in UTC


def transform(user_session: dict) -> dict:
    """Add four fields to one user session, and return it."""
    user_session["processing_timestamp"] = datetime.now(timezone.utc).isoformat()   # 1. now, in UTC, as ISO text

    overall_product_quantity = 0                    # 2. two totals, starting at 0
    overall_in_shopping_cart = 0
    for product in user_session["browse_history"]:
        overall_product_quantity += int(product["quantity"])            # 3. add this product's quantity
        if product["in_shopping_cart"]:                                 # 4. in the cart? add it to the cart total too
            overall_in_shopping_cart += int(product["quantity"])

    user_session["overall_product_quantity"] = overall_product_quantity   # 5. store the totals ...
    user_session["overall_in_shopping_cart"] = overall_in_shopping_cart
    user_session["total_different_products"] = len(                       # ... and the number of DIFFERENT product codes
        {product["product_code"] for product in user_session["browse_history"]})
    return user_session


def route(user_session: dict, dest_streams: dict) -> str:
    """The name of the stream this session goes to: USA, or International."""
    return dest_streams["USA"] if user_session["country"] == "USA" else dest_streams["International"]   # 6.
