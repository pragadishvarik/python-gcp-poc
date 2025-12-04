from google.cloud import pubsub_v1

class PubSubPublisher:
    def __init__(self, project_id, topic_id):
        self.project_id = project_id
        self.topic_id = topic_id
        self.publisher = pubsub_v1.PublisherClient()
        self.topic_path = self.publisher.topic_path(project_id, topic_id)

    def create_topic_if_not_exists(self):
        try:
            self.publisher.get_topic(request={"topic": self.topic_path})
            print(f"Topic already exists: {self.topic_path}")
        except:
            self.publisher.create_topic(request={"name": self.topic_path})
            print(f"Created topic: {self.topic_path}")

class PubSubSubscriber:
    def __init__(self, project_id, subscription_id, topic_id):
        self.project_id = project_id
        self.subscription_id = subscription_id
        self.subscriber = pubsub_v1.SubscriberClient()
        self.publisher = pubsub_v1.PublisherClient()

        self.topic_path = self.publisher.topic_path(project_id, topic_id)
        self.subscription_path = self.subscriber.subscription_path(project_id, subscription_id)

    def create_subscription_if_not_exists(self):
        try:
            self.subscriber.get_subscription(request={"subscription": self.subscription_path})
            print(f"Subscription already exists: {self.subscription_path}")
        except:
            self.subscriber.create_subscription(
                request={
                    "name": self.subscription_path,
                    "topic": self.topic_path,
                }
            )
            print(f"Created subscription: {self.subscription_path}")

    def listen(self, callback):
        """Starts listening for new messages."""
        print(f"Listening on: {self.subscription_path}")
        future = self.subscriber.subscribe(self.subscription_path, callback=callback)
        try:
            future.result()     # keeps it running
        except KeyboardInterrupt:
            future.cancel()
            print("Stopped listening.")
            