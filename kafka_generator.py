from kafka import KafkaProducer
import json
import time
from datetime import datetime
import random

producer=KafkaProducer(bootstrap_servers='localhost:9092')

txn_id=1000
while True:
	data={
		"transaction_id":f"{txn_id}",
		"user_id":f"U{random.randint(1,100)}",
		"amount":random.randint(200,200000)
		
		"location":random.choice(["USA","Canada","UK","India","FraudCountry"]),
		"timestamp":datetime.now().isoformat()
	
	}
	
	producer.send("transactions",json.dumps(data).encode('utf-8'))
	print("Sent:",data)
	txn_id+=1
	time.sleep(1)
	

