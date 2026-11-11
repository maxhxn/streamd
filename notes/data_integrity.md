Lets see the system architecture first:
![System Architecture](../images/jm-data-flow.png)

The data stays at the application address space. From there is travels to Kernel's page cache.

And when the dirty pages evicted from page cache the data is written to disk

The caching strategy OS uses here is write-back strategy.

Use fsync() when it is very important to store the data.
