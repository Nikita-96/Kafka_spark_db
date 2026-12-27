import json
from confluent_kafka import Producer
from time import sleep
from numpy.random import choice, randint
import time
import datetime




conf = {"bootstrap.servers": "localhost:19092"}
k = 0
adViews_dict = {}
adClicks_dict = {}

def getRandomValue() -> tuple[str, str]:
    adViews_dict.clear()
    adClicks_dict.clear()

    country_list = ['ISL', 'DEU', 'SWE', 'ESP', 'UGA', 'JPN', 'BRA']
    site_list = ['site1.ru', 'site2.com', 'site3.com', 'site4.es', 'site5.de', 'site6.jp',
                 'site7.ru', 'site8.com', 'site9.com', 'site10.es', 'site11.de', 'site12.jp']
    ts = time.time() + randint(-10, 0)
    event_time = datetime.datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M:%S')

    ts = time.time() + randint(-20, 0)
    click_time = datetime.datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M:%S')

    ad_id = randint(1, 5)
    country = choice(country_list)
    site = choice(site_list)
    viewing_duration = randint(1, 15)

    adViews_dict['event_time'] = event_time
    adViews_dict['ad_id'] = ad_id
    adViews_dict['country'] = country
    adViews_dict['site'] = site
    adViews_dict['viewing_duration'] = viewing_duration

    adClicks_dict['click_time'] = click_time
    adClicks_dict['ad_id'] = ad_id
    adClicks_dict['country'] = country
    adClicks_dict['site'] = site

    return json.dumps(adViews_dict), json.dumps(adClicks_dict)

producer1 = Producer(conf)
producer2 = Producer(conf)


while k < 5:
    k += 1
    random_data_views, random_data_clicks = getRandomValue()
    print(random_data_views)
    try:
        res = producer1.produce(topic='views_test', value=random_data_views)
        # msg = res.get(timeout=10)
        # print(f""" [+] message_metadata: {msg.topic}, partition: {msg.partition}, offset: {msg.offset}""")
    except Exception as e:
        print(f">>> Error: {e}")
    finally:
        producer1.flush()

    click_is_happend = randint(0, 10)
    if click_is_happend > 5:
        print("+ click:")
        print(random_data_clicks)
        try:
            res = producer2.produce(topic='clicks_test', value=random_data_clicks)
            # msg = res.get(timeout=10)
            # print(f""" [+] message_metadata: {msg.topic}, partition: {msg.partition}, offset: {msg.offset}""")
        except Exception as e:
            print(f">>> Error: {e}")
        finally:
            producer2.flush()
    print("-------------------------------------------------------------------------------------------------")
    sleep(1)

producer1.poll(0)
producer2.poll(0)