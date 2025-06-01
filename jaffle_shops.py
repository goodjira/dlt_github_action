from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator, JSONLinkPaginator
import dlt

client = RESTClient(
    base_url="https://jaffle-shop.scalevector.ai/api/v1/",
    paginator=PageNumberPaginator(
        base_page=1,
        total_path=None,
        maximum_page=300000,
        stop_after_empty_page = True,
    )
)
@dlt.resource(name='orders', parallelized=True)
def orders():
    for page in client.paginate("/orders", params = {
        "page_size": 1000,}):
      #print(f"orders in thread {current_thread().name}")
      yield page

@dlt.resource(name='customers', parallelized=True)
def customers():
    for page in client.paginate("/customers", params = {
        "page_size": 1000,}):
      #print(f"customers in thread {current_thread().name}")
      yield page

@dlt.resource(name='products', parallelized=True)
def products():
    for page in client.paginate("/products", params = {
        "page_size": 1000,}):
      #print(f"products in thread {current_thread().name}")
      yield page

@dlt.source
def jaffle_shops_data_with_parallel():
    return orders, customers, products

pipeline = dlt.pipeline(
  pipeline_name="jaffle_shops",
  destination="duckdb",
  dataset_name="jaffle",
  dev_mode=False
)

load_info = pipeline.run(jaffle_shops_data_with_parallel())
print(pipeline.last_trace)