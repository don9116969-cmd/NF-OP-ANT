"""Read-only subset of https://assets.upstox.com/feed/market-data-feed/v3/MarketDataFeed.proto."""
from google.protobuf import descriptor_pb2 as pb, descriptor_pool, message_factory


def response_type():
    f = pb.FileDescriptorProto(name="upstox_subset.proto", syntax="proto3")
    field = pb.FieldDescriptorProto
    def message(name, *fields):
        m = f.message_type.add(name=name)
        for number, key, kind in fields:
            repeated = isinstance(kind, list)
            if repeated:
                kind = kind[0]
            item = m.field.add(number=number, name=key, label=3 if repeated else 1)
            if isinstance(kind, str):
                item.type, item.type_name = field.TYPE_MESSAGE, "." + kind
            else:
                item.type = kind
    message("Candle", (1,"interval",field.TYPE_STRING),
            *[(i,k,field.TYPE_DOUBLE) for i,k in enumerate(("open","high","low","close"),2)],
            (6,"vol",field.TYPE_INT64), (7,"ts",field.TYPE_INT64))
    message("Bars", (1,"ohlc",["Candle"]))
    message("Market", (4,"bars","Bars"))
    message("Index", (2,"bars","Bars"))
    message("Full", (1,"market","Market"), (2,"index","Index"))
    message("Feed", (2,"full","Full"))
    message("Entry", (1,"key",field.TYPE_STRING), (2,"value","Feed"))
    message("Response", (1,"type",field.TYPE_INT32), (2,"feeds",["Entry"]), (3,"ts",field.TYPE_INT64))
    pool = descriptor_pool.DescriptorPool()
    pool.Add(f)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("Response"))


Response = response_type()
