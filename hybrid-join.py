#!/usr/bin/env python3
"""
Hybrid-join.py (MySQL via PyMySQL) - optimized and FK-safe

This version buffers and upserts stores and suppliers before products
to satisfy foreign key constraints when flushing batched dim_product
inserts.

Requires:
    pip install pymysql
"""

import argparse
import csv
import threading
import time
import zlib
from queue import Queue, Empty
import pymysql
import os
import math
from datetime import datetime
import sys
import getpass

DEFAULT_hS = 10000
DEFAULT_vP = 500
DEFAULT_BATCH = 500
STREAM_SLEEP = 0.0

# === Doubly-linked queue classes ===

# Lightweight node used by DoublyLinkedQueue to store key, pointers and entry id.
def DLLNode_doc():
    """DLLNode: container for a node in the doubly-linked queue (internal)."""
    pass
class DLLNode:
    __slots__ = ('key','prev','next','entry_id')
    def __init__(self, key, entry_id):
        self.key = key
        self.prev = None
        self.next = None
        self.entry_id = entry_id

# DoublyLinkedQueue: simple FIFO queue implemented as a doubly-linked list.
# Provides append, remove and peek_oldest operations and a length check.
def DoublyLinkedQueue_doc():
    """DoublyLinkedQueue: used to track insertion order of stream entries for eviction/peeking."""
    pass
class DoublyLinkedQueue:
    def __init__(self):
        # initialize empty list state
        self.head = None
        self.tail = None
        self._size = 0

    # append: add a new node with key and entry_id to the tail of the queue.
    def append(self, key, entry_id):
        node = DLLNode(key, entry_id)
        if self.tail is None:
            self.head = self.tail = node
        else:
            node.prev = self.tail
            self.tail.next = node
            self.tail = node
        self._size += 1
        return node

    # remove: unlink a given node from the list and adjust head/tail/size.
    def remove(self, node):
        if node.prev:
            node.prev.next = node.next
        else:
            self.head = node.next
        if node.next:
            node.next.prev = node.prev
        else:
            self.tail = node.prev
        node.prev = node.next = None
        self._size -= 1

    # peek_oldest: return the head node without modifying the queue.
    def peek_oldest(self):
        return self.head

    # __len__: return current size of the queue.
    def __len__(self):
        return self._size

# === hashing utility ===

# slot_for_key: deterministic mapping of an arbitrary key to a hash table slot
# using CRC32; returns 0 for None keys. Used to place stream/product keys into in-memory buckets.
def slot_for_key_doc():
    """slot_for_key: compute a slot index for a given key and hash-table size."""
    pass
def slot_for_key(key, hS):
    if key is None:
        return 0
    return zlib.crc32(str(key).encode('utf-8')) % hS

# === DW Writer with batching and FK-safe ordering ===

# DWWriterMySQL: buffers dimension and fact rows in memory, performs batch upserts/inserts,
# and ensures parent dims (store/supplier) are flushed before dependent dims (product) to
# preserve foreign-key safety. Provides per-dimension buffer, SQL templates and flush logic.
def DWWriterMySQL_doc():
    """DWWriterMySQL: batch-upsert writer that maintains buffers for dims and facts and flushes them in FK-safe order."""
    pass
class DWWriterMySQL:
    def __init__(self, mysql_conn_params, batch_size=DEFAULT_BATCH):
        self.conn = pymysql.connect(**mysql_conn_params, autocommit=False)
        self.cur = self.conn.cursor()
        self.batch_size = batch_size

        # buffers (deduplicated maps for dims)
        self.buf_dim_stores = {}        # store_id -> store_name
        self.buf_dim_suppliers = {}     # supplier_id -> supplier_name
        self.buf_dim_products = {}      # product_id -> prod_row
        self.buf_dim_customers = {}     # customer_id -> cust_row
        self.buf_dim_time = {}          # time_id -> time_row_tuple
        self.buf_facts = []             # list of fact tuples

        # prepared SQL strings
        self.sql_upsert_store = """
            INSERT INTO dim_store (store_id, store_name)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE store_name=VALUES(store_name)
        """
        self.sql_upsert_supplier = """
            INSERT INTO dim_supplier (supplier_id, supplier_name)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE supplier_name=VALUES(supplier_name)
        """
        self.sql_upsert_product = """
            INSERT INTO dim_product (product_id, product_category, price, store_id, supplier_id, store_name, supplier_name)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON DUPLICATE KEY UPDATE
              product_category=VALUES(product_category), price=VALUES(price), store_id=VALUES(store_id),
              supplier_id=VALUES(supplier_id), store_name=VALUES(store_name), supplier_name=VALUES(supplier_name)
        """
        self.sql_upsert_customer = """
            INSERT INTO dim_customer (customer_id, gender, age_group, occupation, city_category, stay_in_current_city_years, marital_status)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
              gender=VALUES(gender), age_group=VALUES(age_group), occupation=VALUES(occupation),
              city_category=VALUES(city_category), stay_in_current_city_years=VALUES(stay_in_current_city_years),
              marital_status=VALUES(marital_status)
        """
        self.sql_upsert_time = """
            INSERT INTO dim_time (time_id, date, year, quarter, month, day, weekday, is_weekend, season)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
              date=VALUES(date), year=VALUES(year), quarter=VALUES(quarter),
              month=VALUES(month), day=VALUES(day), weekday=VALUES(weekday),
              is_weekend=VALUES(is_weekend), season=VALUES(season)
        """
        self.sql_insert_fact = """
            INSERT INTO fact_sales
              (order_id, product_id, customer_id, store_id, supplier_id, time_id, quantity, unit_price, revenue, original_txn_ts)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """

    # buffer_store: place a store into the store buffer and flush if buffer reaches batch_size.
    def buffer_store(self, store_id, store_name):
        if store_id is None:
            return
        if store_id not in self.buf_dim_stores:
            self.buf_dim_stores[store_id] = store_name
        if len(self.buf_dim_stores) >= self.batch_size:
            self.flush_stores()

    # buffer_supplier: place a supplier into the supplier buffer and flush when full.
    def buffer_supplier(self, supplier_id, supplier_name):
        if supplier_id is None:
            return
        if supplier_id not in self.buf_dim_suppliers:
            self.buf_dim_suppliers[supplier_id] = supplier_name
        if len(self.buf_dim_suppliers) >= self.batch_size:
            self.flush_suppliers()

    # buffer_product: buffer a product row, also ensures its parent store/supplier are buffered,
    # and flushes parents before products when product buffer reaches batch_size.
    def buffer_product(self, prod_row):
        key = prod_row.get('Product_ID')
        if key:
            # buffer store and supplier from product row too
            sid = prod_row.get('storeID')
            supid = prod_row.get('supplierID')
            try:
                sid_val = int(sid) if sid not in (None,'') else None
            except:
                sid_val = None
            try:
                supid_val = int(supid) if supid not in (None,'') else None
            except:
                supid_val = None
            if sid_val is not None:
                self.buffer_store(sid_val, prod_row.get('storeName'))
            if supid_val is not None:
                self.buffer_supplier(supid_val, prod_row.get('supplierName'))

            self.buf_dim_products[key] = prod_row
        if len(self.buf_dim_products) >= self.batch_size:
            # make sure parents exist before products
            self.flush_stores()
            self.flush_suppliers()
            self.flush_products()

    # buffer_customer: buffer a customer row, flush when customer buffer reaches batch_size.
    def buffer_customer(self, cust_row):
        key = cust_row.get('Customer_ID')
        if key:
            self.buf_dim_customers[key] = cust_row
        if len(self.buf_dim_customers) >= self.batch_size:
            self.flush_customers()

    # buffer_time: buffer a time dimension row keyed by time_id, flush when full.
    def buffer_time(self, time_id, time_row_tuple):
        if time_id:
            self.buf_dim_time[time_id] = time_row_tuple
        if len(self.buf_dim_time) >= self.batch_size:
            self.flush_times()

    # buffer_fact: append a fact tuple to the fact buffer and trigger a full flush when it grows to batch_size.
    def buffer_fact(self, fact_tuple):
        self.buf_facts.append(fact_tuple)
        # if fact buffer grows to batch size, flush everything (parents first)
        if len(self.buf_facts) >= self.batch_size:
            self.flush_all()

    # flush_stores: batch upsert buffered stores to dim_store, commit on success, rollback+raise on failure.
    def flush_stores(self):
        if not self.buf_dim_stores:
            return
        vals = [(k, v) for k, v in self.buf_dim_stores.items()]
        try:
            self.cur.executemany(self.sql_upsert_store, vals)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            print("[flush_stores] Error:", e)
            raise
        finally:
            self.buf_dim_stores.clear()

    # flush_suppliers: batch upsert buffered suppliers to dim_supplier with error handling.
    def flush_suppliers(self):
        if not self.buf_dim_suppliers:
            return
        vals = [(k, v) for k, v in self.buf_dim_suppliers.items()]
        try:
            self.cur.executemany(self.sql_upsert_supplier, vals)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            print("[flush_suppliers] Error:", e)
            raise
        finally:
            self.buf_dim_suppliers.clear()

    # flush_products: transform buffered product rows to typed tuples and batch upsert to dim_product.
    def flush_products(self):
        if not self.buf_dim_products:
            return
        vals = []
        for prod in self.buf_dim_products.values():
            try:
                price_val = float(prod.get('price$')) if prod.get('price$') not in (None,'') else None
            except:
                price_val = None
            vals.append((
                prod.get('Product_ID'),
                prod.get('Product_Category'),
                price_val,
                (int(prod.get('storeID')) if prod.get('storeID') not in (None,'') else None),
                (int(prod.get('supplierID')) if prod.get('supplierID') not in (None,'') else None),
                prod.get('storeName'),
                prod.get('supplierName')
            ))
        try:
            self.cur.executemany(self.sql_upsert_product, vals)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            print("[flush_products] Error:", e)
            raise
        finally:
            self.buf_dim_products.clear()

    # flush_customers: batch upsert buffered customers to dim_customer, with basic numeric conversions.
    def flush_customers(self):
        if not self.buf_dim_customers:
            return
        vals = []
        for cust in self.buf_dim_customers.values():
            vals.append((
                cust.get('Customer_ID'),
                cust.get('Gender'),
                cust.get('Age'),
                cust.get('Occupation'),
                cust.get('City_Category'),
                (int(cust.get('Stay_In_Current_City_Years')) if cust.get('Stay_In_Current_City_Years') and str(cust.get('Stay_In_Current_City_Years')).isdigit() else None),
                (int(cust.get('Marital_Status')) if cust.get('Marital_Status') and str(cust.get('Marital_Status')).isdigit() else None)
            ))
        try:
            self.cur.executemany(self.sql_upsert_customer, vals)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            print("[flush_customers] Error:", e)
            raise
        finally:
            self.buf_dim_customers.clear()

    # flush_times: batch upsert buffered time rows to dim_time.
    def flush_times(self):
        if not self.buf_dim_time:
            return
        vals = list(self.buf_dim_time.values())
        try:
            self.cur.executemany(self.sql_upsert_time, vals)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            print("[flush_times] Error:", e)
            raise
        finally:
            self.buf_dim_time.clear()

    # flush_facts: batch insert buffered facts into fact_sales; does not attempt FK checks here.
    def flush_facts(self):
        if not self.buf_facts:
            return
        try:
            self.cur.executemany(self.sql_insert_fact, self.buf_facts)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            print("[flush_facts] Error:", e)
            raise
        finally:
            self.buf_facts.clear()

    # flush_all: orchestrates a full flush in FK-safe order (stores->suppliers->products->customers->times->facts).
    def flush_all(self):
        # FK safe order: stores -> suppliers -> products -> customers -> times -> facts
        if self.buf_dim_stores:
            self.flush_stores()
        if self.buf_dim_suppliers:
            self.flush_suppliers()
        if self.buf_dim_products:
            self.flush_products()
        if self.buf_dim_customers:
            self.flush_customers()
        if self.buf_dim_time:
            self.flush_times()
        if self.buf_facts:
            self.flush_facts()

    # close: attempt a final flush and then close DB cursor and connection safely.
    def close(self):
        try:
            self.flush_all()
        except Exception as e:
            print("[DWWriterMySQL.close] flush_all error:", e)
        try:
            self.cur.close()
            self.conn.close()
        except:
            pass

# === HybridJoin worker (same logic as before, using buffer_* calls) ===

# HybridJoinMySQL: in-memory hash-with-partitioning hybrid join between transactional stream
# and disk-backed master partitions. Loads master tables into partitions, streams transactions,
# matches by product_id, enriches events with product/customer/time, and buffers to DWWriter.
def HybridJoinMySQL_doc():
    """HybridJoinMySQL: coordinates stream loading, in-memory hash table and partition probing to enrich facts."""
    pass
class HybridJoinMySQL:
    def __init__(self, transactional_csv, customer_csv, product_csv,
                 mysql_conn_params, hS=DEFAULT_hS, vP=DEFAULT_vP, batch_size=DEFAULT_BATCH):
        self.transactional_csv = transactional_csv
        self.customer_csv = customer_csv
        self.product_csv = product_csv
        self.hS = hS
        self.vP = vP
        self.batch_size = batch_size
        self.stream_buffer = Queue()
        self.hash_table = {}
        self.queue = DoublyLinkedQueue()
        self.entry_id_seq = 0
        self.entry_lock = threading.Lock()
        self.w = hS
        self.dw = DWWriterMySQL(mysql_conn_params, batch_size=batch_size)
        self.prod_partitions = {}
        self.num_prod_partitions = 1
        self.products_index = {}
        self.customers_index = {}
        self._load_masters_into_partitions()

        self.processed = 0
        self.matches = 0

    # _load_masters_into_partitions: read product and customer master CSVs into memory,
    # partition products into vP-sized lists, and build quick lookup indices for joins.
    def _load_masters_into_partitions(self):
        rows = []
        with open(self.product_csv, 'r', encoding='utf-8') as f:
            r = csv.DictReader(f)
            for row in r:
                rows.append(row)
                pid = row.get('Product_ID')
                if pid:
                    self.products_index[pid] = row
        total = len(rows)
        if total == 0:
            self.num_prod_partitions = 1
            self.prod_partitions[0] = []
        else:
            self.num_prod_partitions = max(1, math.ceil(total / self.vP))
            for pid in range(self.num_prod_partitions):
                self.prod_partitions[pid] = []
            for row in rows:
                pid = row.get('Product_ID')
                part = (zlib.crc32(str(pid).encode()) % self.num_prod_partitions)
                self.prod_partitions[part].append(row)

        with open(self.customer_csv, 'r', encoding='utf-8') as f:
            r = csv.DictReader(f)
            for row in r:
                cid = row.get('Customer_ID')
                if cid:
                    self.customers_index[cid] = row

        print(f"[HybridJoin] Loaded product master: {total} rows into {self.num_prod_partitions} partitions (vP={self.vP}).")
        print(f"[HybridJoin] Loaded customer master: {len(self.customers_index)} rows into memory.")

    # start: spawn producer and worker threads (daemon) to process stream and run hybrid join.
    def start(self):
        self.producer_thread = threading.Thread(target=self.stream_producer, daemon=True)
        self.worker_thread = threading.Thread(target=self.hybrid_worker, daemon=True)
        self.producer_thread.start()
        self.worker_thread.start()

    # stream_producer: read transactional CSV line-by-line, normalize fields into a small tuple,
    # and push into an in-memory stream buffer queue for the worker to consume.
    def stream_producer(self):
        print("[producer] Starting stream producer...")
        with open(self.transactional_csv, 'r', encoding='utf-8') as f:
            r = csv.DictReader(f)
            for row in r:
                stream_tuple = {
                    'order_id': row.get('orderID') or row.get('orderId') or row.get('order_id'),
                    'customer_id': row.get('Customer_ID'),
                    'product_id': row.get('Product_ID'),
                    'quantity': row.get('quantity') or 1,
                    'date': row.get('date'),
                }
                self.stream_buffer.put(stream_tuple)
                if STREAM_SLEEP > 0:
                    time.sleep(STREAM_SLEEP)
        print("[producer] Completed reading transactional CSV (stream end). Producer exiting.")
        return

    # hybrid_worker: main loop that consumes up to 'w' tuples into an in-memory hash table,
    # probes the appropriate product partition for matches, enriches matched tuples (buffering
    # dims and facts to DWWriter), and evicts matched entries from in-memory structures.
    def hybrid_worker(self):
        print("[worker] HYBRIDJOIN worker started.")
        while True:
            loaded = 0
            # Load up to w tuples from stream buffer
            while self.w > 0:
                try:
                    tup = self.stream_buffer.get_nowait()
                except Empty:
                    break
                with self.entry_lock:
                    slot = slot_for_key(tup['product_id'], self.hS)
                    entry_id = self.entry_id_seq
                    self.entry_id_seq += 1
                    node = self.queue.append(tup['product_id'], entry_id)
                    entry = {'id': entry_id, 'tuple': tup, 'queue_node': node}
                    self.hash_table.setdefault(slot, []).append(entry)
                    self.w -= 1
                    loaded += 1
                self.stream_buffer.task_done()
            if loaded > 0:
                print(f"[worker] Loaded {loaded} tuples into hash table (w now={self.w}).")

            # If nothing to do and buffer empty -> finish
            if len(self.queue) == 0 and self.stream_buffer.empty():
                print("[worker] Queue empty and stream buffer empty. Worker finishing.")
                break

            head = self.queue.peek_oldest()
            if not head:
                time.sleep(0.01)
                continue
            oldest_key = head.key
            part_id = 0
            if oldest_key is not None and len(self.prod_partitions) > 0:
                part_id = zlib.crc32(str(oldest_key).encode()) % self.num_prod_partitions
            disk_buffer = self.prod_partitions.get(part_id, [])[:self.vP]

            matched_in_round = 0
            for prod_row in disk_buffer:
                prod_id = prod_row.get('Product_ID')
                if prod_id is None:
                    continue
                slot = slot_for_key(prod_id, self.hS)
                with self.entry_lock:
                    bucket = self.hash_table.get(slot, [])
                    for entry in bucket[:]:
                        tup = entry['tuple']
                        if tup['product_id'] == prod_id:
                            # Buffer parents, product, customer, time, and fact (no immediate commit)
                            cust_row = self.customers_index.get(tup['customer_id'])
                            # Buffer product (which also buffers store & supplier)
                            self.dw.buffer_product(prod_row)
                            # Buffer customer
                            if cust_row:
                                self.dw.buffer_customer(cust_row)
                            # Buffer time (compute tuple)
                            time_str = tup.get('date')
                            if time_str:
                                dt = None
                                try:
                                    dt = datetime.fromisoformat(time_str)
                                except:
                                    try:
                                        dt = datetime.strptime(time_str, '%Y-%m-%d %H:%M:%S')
                                    except:
                                        try:
                                            dt = datetime.strptime(time_str, '%Y-%m-%d')
                                        except:
                                            dt = None
                                if dt:
                                    day = dt.date()
                                    year = dt.year
                                    month = dt.month
                                    daynum = dt.day
                                    weekday = dt.weekday()
                                    is_weekend = 1 if weekday >= 5 else 0
                                    month_to_season = {12:'Winter',1:'Winter',2:'Winter',3:'Spring',4:'Spring',5:'Spring',
                                                       6:'Summer',7:'Summer',8:'Summer',9:'Fall',10:'Fall',11:'Fall'}
                                    season = month_to_season.get(month, None)
                                    time_vals = (day.isoformat(), day.isoformat(), year, ((month-1)//3 + 1), month, daynum, weekday, is_weekend, season)
                                    self.dw.buffer_time(day.isoformat(), time_vals)

                            # Prepare fact tuple
                            try:
                                unit_price_v = float(prod_row.get('price$')) if prod_row.get('price$') not in (None,'') else 0.0
                            except:
                                unit_price_v = 0.0
                            qty = int(tup.get('quantity') or 0)
                            revenue = qty * unit_price_v
                            fact_tuple = (
                                tup.get('order_id'),
                                prod_id,
                                tup.get('customer_id'),
                                (int(prod_row.get('storeID')) if prod_row.get('storeID') not in (None,'') else None),
                                (int(prod_row.get('supplierID')) if prod_row.get('supplierID') not in (None,'') else None),
                                (tup.get('date').split(' ')[0] if tup.get('date') else None),
                                qty,
                                unit_price_v,
                                revenue,
                                (tup.get('date') if tup.get('date') else None)
                            )
                            self.dw.buffer_fact(fact_tuple)

                            # remove matched stream tuple from memory structures
                            try:
                                bucket.remove(entry)
                            except ValueError:
                                pass
                            try:
                                self.queue.remove(entry['queue_node'])
                            except Exception:
                                pass
                            self.w += 1
                            matched_in_round += 1
                            self.matches += 1
                            self.processed += 1
                    if len(bucket) == 0:
                        self.hash_table.pop(slot, None)

            if matched_in_round > 0:
                print(f"[worker] Matched & buffered {matched_in_round} tuples from partition {part_id}. w={self.w}")

            time.sleep(0.01)

        # final flush
        print("[worker] Final flush (stores->suppliers->products->customers->times->facts)...")
        self.dw.flush_all()
        print(f"[worker] Done. Processed {self.processed} enriched fact rows; matches={self.matches}.")
        self.dw.close()

# === helpers for DB params and arg parsing ===

# get_mysql_connection_params_interactive: return a dictionary of connection parameters
# suitable for pymysql.connect (defaults provided; replace password as needed).
def get_mysql_connection_params_interactive_doc():
    """get_mysql_connection_params_interactive: returns default MySQL connection params dict."""
    pass
def get_mysql_connection_params_interactive():
    return {
        'host': 'localhost',
        'port': 3306,
        'user': 'root',
        'password': '123456',   # ← Put your MySQL root password here if needed
        'database': 'dw_proj',
        'charset': 'utf8mb4',
        'cursorclass': pymysql.cursors.Cursor
    }

# parse_args: command-line argument parsing for transaction, customer, product file paths
# and tuning parameters for hash slots, partition size and batch size.
def parse_args_doc():
    """parse_args: define and parse CLI arguments for file inputs and tuning parameters."""
    pass
def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument('--transactions', required=True, help='Path to transactional_data.csv')
    parser.add_argument('--customers', required=True, help='Path to customer_master_data.csv')
    parser.add_argument('--products', required=True, help='Path to product_master_data.csv')
    parser.add_argument('--hS', type=int, default=DEFAULT_hS, help='Hash table slots (default 10000)')
    parser.add_argument('--vP', type=int, default=DEFAULT_vP, help='Disk partition size (default 500)')
    parser.add_argument('--batch', type=int, default=DEFAULT_BATCH, help='DB batch size for upserts/inserts (default 500)')
    return parser.parse_args()

# main: validate file presence, construct connection params, instantiate HybridJoinMySQL,
# start processing threads and wait for completion.
def main_doc():
    """main: entrypoint that wires together argument parsing, validation and HybridJoin execution."""
    pass
def main():
    args = parse_args()
    for p in [args.transactions, args.customers, args.products]:
        if not os.path.exists(p):
            print(f"Error: file not found: {p}")
            sys.exit(1)
    mysql_conn_params = get_mysql_connection_params_interactive()
    hj = HybridJoinMySQL(args.transactions, args.customers, args.products,
                         mysql_conn_params, hS=args.hS, vP=args.vP, batch_size=args.batch)
    hj.start()
    hj.producer_thread.join()
    hj.worker_thread.join()
    print("[main] Hybrid join finished.")

if __name__ == '__main__':
    main()
