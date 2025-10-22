*Copyright Stefania Fintina, 334CA*

# BitTorrent


The `goal` of this project is to simulate the `core` functionality of the `BitTorrent` protocol using `MPI` for distributed communication and `threads` for concurrency within each `peer`. The `tracker` coordinates the `swarms` (peers sharing specific files), while the peers `download` and `upload` file segments.

My implementation `works` as required but isn't particularly `efficient`. Each peer `downloads` all its missing segments from the `first` peer that has them, without balancing the load or making use of other available peers in the swarm.

The implementation consists of `two` main components:

* `Tracker`: responsible for maintaining swarms of peers for each file.
* `Peers`: Distributed entities that upload and download file segments from each other.

The `tracker` starts by `waiting` for peers to `send` information about the files they `own`. `Each` peer informs the tracker about the `files` it has, along with their `segment` `hashes`. Using this information, the tracker builds `swarms—lists` of peers that have specific `file segments`. The tracker’s primary role is to provide this swarm information to peers on request and to `update` the swarms `dynamically` as peers `join` or `finish` downloading files. Once `all` peers have `completed` their downloads, the tracker sends `termination` signals to shut down the system.

Each peer begins by `reading` an input file that specifies:

    1. The files it `already` `owns` and the `segments` for each.
    2. The files it `needs` to download.

The `peer` then `communicates` this information to the `tracker`. This setup ensures that the tracker knows what `files` are `available` in the system and which `peers` can contribute to their distribution.

The `download` process is managed by a dedicated `thread` for each peer. A peer starts by `asking` the tracker for the swarm of peers that have the `desired` `file`. It then `sequentially` downloads the `missing` segments from the first peer in the swarm. After `downloading` `10` segments, the peer queries the tracker again for an `updated` `swarm` list, allowing it to adjust for any changes in the system (for example `new peers` joining the swarm). Once `all segments` of a file are downloaded, the peer saves the file `locally` and `informs` the tracker.

`All` segments are downloaded from the `first` `available` peer in the swarm, which is inefficient.

Each `peer` also has an `upload` `thread` that listens for `requests` from other peers. When a peer `receives` a request for a file segment, it `checks` if the requested segment `exists` locally. If it does, the peer responds with an `ACK`; otherwise, it sends a failure message. The `upload thread` runs `continuously`, ensuring that peers can share their files with others even `while downloading` segments for themselves.

Once a peer `completes` downloading `all` required files, it `notifies` the `tracker` and continues to act as a `seed`, serving segments to other peers. When `all` peers have `completed` their tasks, the tracker `shuts` down the system by sending a `termination` signal to all processes.

Within each peer, I used `PThreads` to enable concurrent `uploading` and `downloading`. Two threads run simultaneously:
    1. Download Thread: it `communicates` with the `tracker` to get the swarm and then requests segments from other peers.
    2. Upload Thread: this `ensures` that peers `contribute` to the `network` while also `downloading` files for themselves.

The `DownloadArgs` structure contains the data `needed` by the download thread to fetch missing file segments from `other` `peers`.
* `rank` -> Represents the MPI rank of the peer
* `files` -> 
    * The `key` is the `name` of the file
    * The `value` is a vector of `segment hashes` that the peer `owns` for that file
* filesToDownload -> a list of files that the peer `needs to download`
* mutex -> A pointer to a mutex used for `thread-safe` access to shared data structures, like files

The `UploadArgs` structure is used by the upload thread to handle requests from other peers for file segments. It ensures the upload thread has all the necessary information to respond to incoming requests.
* `rank` -> Represents the `MPI rank` of the peer.
* `files` -> this map `allows` the `upload thread` to check whether the requested segment `exists locally` before responding to a peer
    * The `key` is the file `name`
    * The `value` is a vector of `segment hashes` owned by the peer for that file.
* mutex -> `pointer` to a mutex for `thread-safe` access to the files map.