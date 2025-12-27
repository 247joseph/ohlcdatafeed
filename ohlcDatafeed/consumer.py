import threading
import queue
import traceback

class Consumer(threading.Thread):
    """
    Seis data consumer and processor.
    
    This object contains reference to Seis and callback function
    which will be called when new data bar becomes available for
    that Seis. Data reception and calling callback function is 
    done in a separate thread which the user must start by calling
    start() method.
    """
    
    def __init__(self, seis, callback):
        """
        Initialize Consumer.
        
        Args:
            seis (Seis): Consumer receives data bar from this Seis.
            callback (func): Reference to a function to be called when new data available,
                            function prototype must be func_name(seis, data).
        """
        super().__init__()

        self._buffer = queue.Queue()               
        self.seis = seis
        self.callback = callback
        # Use f-string for name creation
        self.name = f"{self.callback.__name__}_{self.seis.symbol}_{seis.exchange}_{seis.interval.value}"
    
    def __repr__(self):
        """
        Return string representation of the object.
        """
        return f'Consumer({repr(self.seis)},{self.callback.__name__})'
    
    def __str__(self):
        """
        Return string description of the object.
        """
        return f'{repr(self.seis)},callback={self.callback.__name__}'
    
    def run(self):
        """
        Callback thread task execution loop.
        """
        while True:
            data = self._buffer.get()
            if data is None:
                break

            try: # in case user provided function throws an exception
                self.callback(self.seis, data)
            except Exception as e: # remove the consumer from Seis and close down gracefully
                self.del_consumer()
                self.seis = None # delete references
                self.callback = None
                self._buffer = None
                raise e from None
        
        self.seis = None # delete references
        self.callback = None
        self._buffer = None
    
    def put(self, data):
        """
        Put new data into buffer to be processed.
        
        Args:
            data (pandas.DataFrame): Contains single bar data retrieved from TradingView.
        """
        self._buffer.put(data)
    
    def del_consumer(self, timeout=-1):
        """
        Stop the callback thread and remove from Seis.
        
        Args:
            timeout (int, optional): Maximum time to wait in seconds for return, result is -1 (blocking).
        
        Returns:
            bool: True if successful, False if timed out.
        """
        return self.seis.del_consumer(self, timeout)
    
    def stop(self):
        """
        Stop the data processing and callback thread.
        """
        self._buffer.put(None)        