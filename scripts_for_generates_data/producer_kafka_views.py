from kafka import KafkaProducer
from json import dumps
from kafka.errors import KafkaError
from time import sleep
from numpy.random import choice, randint
import time
import datetime


def getRandomValue():
    new_dict = {}

    country_list = ['ISL', 'DEU', 'SWE', 'ESP', 'UGA', 'JPN']
    site_list = ['site1.ru', 'site2.com', 'site3.com', 'site4.es', 'site5.de', 'site6.jp',
                 'site7.ru', 'site8.com', 'site9.com', 'site10.es', 'site11.de', 'site12.jp']
    ts = time.time() + randint(-15, 0)
    event_time = datetime.datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M:%S')

    new_dict['event_time'] = event_time
    new_dict['ad_id'] = randint(1, 5)
    new_dict['country'] = choice(country_list)
    new_dict['site'] = choice(site_list)
    new_dict['viewing_duration'] = randint(1, 15)

    return new_dict


producer = KafkaProducer(bootstrap_servers=['localhost:9092'],#тут поменять
                         value_serializer=lambda x: dumps(x).encode('utf-8'),
                         compression_type='gzip')

topic_name = 'adViews' #тут тоже подумать

k = 0
while k < 60:
    k += 1
    random_data = getRandomValue()
    print(random_data)
    try:
        future = producer.send(topic=topic_name, value=random_data)
        message_metadata = future.get(timeout=10)

        print(
            f"""[+] message_metadata: {message_metadata.topic}, partition: {message_metadata.partition}, offset: {message_metadata.offset}""")
    except Exception as e:
        print(f">>> Error: {e}")
    finally:
        producer.flush()
    sleep(1)

producer.close()