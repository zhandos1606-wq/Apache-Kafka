class Order:
    # Структура заказа
    def __init__(self, order_id, customer, amount, status):
        self.order_id = order_id
        self.customer = customer
        self.amount = amount
        self.status = status
    # Преобразование заказа для следующей сериализации в JSON
    def to_dict(self):
        return {
            "order_id": self.order_id,
            "customer": self.customer,
            "amount": self.amount,
            "status": self.status
        }