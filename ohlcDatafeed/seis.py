import ohlcDatafeed

class Seis(object):
    """
    Symbol, exchange and interval data set.
    
    Holds a unique set of symbol, exchange and interval 
    values in addition to keeping a set of consumers 
    instances for this set.
    """

    def __init__(self, symbol, exchange, interval):
        """
        Initialize Seis instance.
        
        Args:
            symbol (str): Ticker string for symbol.
            exchange (str): Exchange where symbol is listed.
            interval (ohlcDatafeed.Interval): Chart interval.
        """
        self._symbol = symbol
        self._exchange = exchange
        self._interval = interval
        
        self._ohlcdatafeed = None 
        self._consumers = []
        # datetime of the data bar that was last retrieved from TradingView
        self._updated = None 
    
    def __eq__(self, other):
        """
        Compare two seis instances to decide if they are equal.
        
        Instances are equal if symbol, exchange and interval attributes
        are of same value.
        """
        if isinstance(other, self.__class__): # make sure that they are the same class 
            if self.symbol == other.symbol and self.exchange == other.exchange and self.interval == other.interval: # these attributes need to be identical
                return True
        # TODO : add an option to compare Seis with list and tuple containing 3 string elements (symb, exch, inter)
        
        return False
    
    def __repr__(self):
        """
        Return string representation of the object.
        """
        return f'Seis("{self._symbol}","{self._exchange}",{self._interval})'
    
    def __str__(self):
        """
        Return string description of the object.
        """
        return f"symbol='{self._symbol}',exchange='{self._exchange}',interval='{self._interval.name}'"

    @property # read-only attribute
    def symbol(self):
        """Return symbol."""
        return self._symbol
    
    @property # read-only attribute
    def exchange(self):
        """Return exchange."""
        return self._exchange
    
    @property # read-only attribute
    def interval(self):
        """Return interval."""
        return self._interval
    
    @property
    def ohlcdatafeed(self):
        """Return associated OhlcDatafeedLive instance."""
        return self._ohlcdatafeed
    
    @ohlcdatafeed.setter
    def ohlcdatafeed(self, value):
        """Set associated OhlcDatafeedLive instance."""
        if (self._ohlcdatafeed) is not None:
            raise AttributeError("Cannot overwrite attribute, need to delete it first")
        elif not isinstance(value, ohlcDatafeed.OhlcDatafeedLive):
            raise ValueError("Argument must be instance of OhlcDatafeed") 
        else:
            self._ohlcdatafeed = value
    
    @ohlcdatafeed.deleter
    def ohlcdatafeed(self):
        """Delete associated OhlcDatafeedLive instance."""
        self._ohlcdatafeed = None
    
    def new_consumer(self, callback, timeout=-1):
        """
        Create a new consumer and add to Seis.
        
        Args:
            callback (func): Function to call when new data produced.
            timeout (int, optional): Maximum time to wait in seconds for return, result is -1 (blocking).
        
        Returns:
            ohlcDatafeed.Consumer: Consumer instance. If timeout was specified and expired then False will be returned.
        
        Raises:
            NameError: If no OhlcDatafeedLive reference is added for this Seis.
        """
        if self._ohlcdatafeed is None:
            raise NameError("OhlcDatafeed not provided")
        
        # methods go through ohlcdatafeed to acquire lock and make it thread safe
        return self._ohlcdatafeed.new_consumer(self, callback, timeout) 
    
    def del_consumer(self, consumer, timeout=-1):
        """
        Remove consumer from Seis.
        
        Args:
            consumer (ohlcDatafeed.Consumer): Consumer instance.
            timeout (int, optional): Maximum time to wait in seconds for return, default is -1 (blocking).
        
        Returns:
            bool: True if successful, False if timed out.
        
        Raises:
            NameError: If no OhlcDatafeedLive reference is added for this Seis.
        """
        if self._ohlcdatafeed is None:
            raise NameError("OhlcDatafeed not provided")
        
        return self._ohlcdatafeed.del_consumer(consumer, timeout) 
    
    def add_consumer(self, consumer):
        """
        Add consumer into Seis, not for direct use.
        
        This methods is not for direct calling by the
        user, but for OhlcDatafeedLive instance to 
        perform operations in the background.
        
        Args:
            consumer (ohlcDatafeed.Consumer): Consumer instance.
        """
        self._consumers.append(consumer)
        
    def pop_consumer(self, consumer):
        """
        Remove consumer from Seis, not for direct use.
        
        This methods is not for direct calling by the
        user, but for OhlcDatafeedLive instance to 
        perform operations in the background.
        
        Args:
            consumer (ohlcDatafeed.Consumer): Consumer instance.
            
        Raises:
            NameError: If consumer does not exist in the list.
        """
        if consumer not in self._consumers:
            raise NameError("Consumer does not exist in the list")
        self._consumers.remove(consumer)
    
    def is_new_data(self, data):
        """
        Check if datas datetime is newer than previous datas datetime.
        
        Args:
            data (pandas.DataFrame): Contains retrieved data and datetime.
        
        Returns:
            bool: True is new, False otherwise.
        """
        if self._updated != data.index.to_pydatetime()[0]: 
            self._updated = data.index.to_pydatetime()[0] # update the datetime of the last sample
            return True
        
        return False
   
    def get_hist(self, n_bars=10, timeout=-1):
        """
        Get historic data for this Seis.
        
        Args:
            n_bars (int, optional): Number of historic bars to retrieve, defaults to 10.
            timeout (int, optional): Maximum time to wait in seconds for return, default is -1 (blocking).
        
        Returns:
            pandas.DataFrame: DataFrame containing data bars or if timeout was specified and timed out then False will be returned.
            
        Raises:
            NameError: If no OhlcDatafeedLive reference is added for this Seis.
        """
        if self._ohlcdatafeed is None:
            raise NameError("OhlcDatafeed not provided")
        
        return self._ohlcdatafeed.get_hist(symbol=self._symbol, exchange=self._exchange, interval=self._interval, n_bars=n_bars, timeout=timeout) 
    
    def del_seis(self, timeout=-1):
        """
        Remove Seis from ohlcDatafeedLive where it is listed.
        
        Args:
            timeout (int, optional): Maximum time to wait in seconds for return, default is -1 (blocking).
            
        Returns:
            bool: True if successful, False if timed out.
            
        Raises:
            NameError: If no OhlcDatafeedLive reference is added for this Seis.
        """
        if self._ohlcdatafeed is None:
            raise NameError("OhlcDatafeed not provided")
        
        return self._ohlcdatafeed.del_seis(self, timeout)
    
    def get_consumers(self):
        """
        Return a list of consumers for this Seis.
        
        Returns:
            list: Contains all consumer instances registered for this Seis.
        """
        return self._consumers
    