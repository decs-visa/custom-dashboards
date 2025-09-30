import os
import asyncio

from dotenv import load_dotenv

from autobahn.asyncio.wamp import ApplicationRunner
from autobahn.asyncio.wamp import ApplicationSession
from autobahn.wamp import auth
from autobahn.wamp.message import Welcome
from autobahn.wamp.types import CloseDetails

from sqlalchemy import create_engine, insert
from sqlalchemy import MetaData, Table, Column, Integer, Float

class Component(ApplicationSession):

    def onWelcome(self, welcome: Welcome) -> str | None:
        return super().onWelcome(welcome)
    
    def onConnect(self):
        user=self.config.extra['user_name']
        try:
            self.join(self.config.realm, ["wampcra"], user)
        except Exception as e:
            self.leave()

    def onChallenge(self, challenge):
        user=self.config.extra['user_name']
        user_secret=self.config.extra['user_secret']
        if challenge.method == "wampcra":
            if 'salt' in challenge.extra:
                # salted secret
                key = auth.derive_key(user_secret,
                                        challenge.extra['salt'],
                                        challenge.extra['iterations'],
                                        challenge.extra['keylen'])
            else:
                # plain, unsalted secret
                key = user_secret
            # compute signature for challenge, using the key
            signature = auth.compute_wcs(key, challenge.extra['challenge'])
            return signature
        raise NotImplementedError(f"Invalid authmethod {challenge.method}")
    
    def onLeave(self, details: CloseDetails):
        return super().onLeave(details)

    def onDisconnect(self):
        asyncio.get_event_loop().stop()

    async def onJoin(self, details):
        print("Joined realm")
        print("Connect to DB")

        metadata_obj = MetaData()
        self.user_table = Table(
            self.config.extra['db_table'],
            metadata_obj,
            Column("timestamp", Integer, primary_key=True, index=True),
            Column("data", Float),
        )

        self.db_engine=create_engine(f"sqlite+pysqlite:///{self.config.extra['db_path']}")
        metadata_obj.create_all(self.db_engine)

        # define callback for given subscriptions...
        await self.subscribe(self.on_event, 'oi.decs.temperature_control.G-S701.temperature')

    def on_event(self, *args, **kwargs):
        #print("Got event: {}".format(args))
        ts=int(args[2]*1E9)+args[3]
        val=args[4]
        print(f"{ts}\t{val}")
        with self.db_engine.connect() as conn:
            result = conn.execute(
                insert(self.user_table).values(timestamp=ts, data=val)
            )
            conn.commit()
        #self.leave() # can be used to exit after a single event - for testing

def main():

    load_dotenv('./.env', verbose=True)
    user =         os.getenv("WAMP_USER")
    user_secret =  os.getenv("WAMP_USER_SECRET")
    url =          os.getenv("WAMP_ROUTER_URL")
    realm =        os.getenv("WAMP_REALM")

    runner = ApplicationRunner(url, realm, extra=dict(
            user_name=user,
            user_secret=user_secret,
            db_path='./test_2.db',  # SET THESE
            db_table='ptr_h20_in')) # VALUES
    
    runner.run(Component)

if __name__ == "__main__":
    main()