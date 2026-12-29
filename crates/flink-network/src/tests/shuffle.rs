use super::transport::Faults;
use super::*;
use flink_core::ResourceID;

fn descriptor(id: ResultPartitionID) -> ShuffleDescriptor {
    ShuffleDescriptor {
        partition: PartitionDescriptor {
            partition_id: id,
            partition_type: ResultPartitionType::PipelinedBounded,
            num_subpartitions: 2,
            max_parallelism: 128,
        },
        producer: ResourceID::new("producer"),
        address: None,
    }
}

fn input(d: &ShuffleDescriptor) -> InputGateDeploymentDescriptor {
    InputGateDeploymentDescriptor {
        consumed_result: d
            .partition
            .partition_id
            .partition_id
            .intermediate_data_set_id,
        consumed_subpartitions: 0..2,
        channels: vec![d.clone()],
    }
}

#[test]
fn master_requires_registered_jobs_and_pipelined_partitions() -> Result<()> {
    let master = LocalShuffleMaster::new();
    let job = JobID::new();
    let d = descriptor(id());
    let register = |p| run(master.register_partition_with_producer(job, p, d.producer.clone()));
    assert!(register(d.partition.clone()).is_err());
    master.register_job(job)?;
    let mut invalid = d.partition.clone();
    invalid.partition_type = ResultPartitionType::Blocking;
    assert!(register(invalid).is_err());
    let registered = register(d.partition.clone())?;
    assert_eq!(registered.producer, d.producer);
    assert_eq!(registered.partition.partition_id, d.partition.partition_id);
    assert!(registered.address.is_none());
    master.release_partition_externally(registered)?;
    master.unregister_job(job);
    assert!(register(d.partition.clone()).is_err());
    Ok(())
}

#[test]
fn gate_deployed_before_producer_wakes_and_resolves_each_subpartition() -> Result<()> {
    let env = LocalShuffleEnvironment::new(8)?;
    let id = id();
    let d = descriptor(id);
    assert!(env.create_input_gates(attempt(), &[input(&d)]).is_err());
    assert_eq!(env.start()?, 0);
    let mut gates = env.create_input_gates(attempt(), &[input(&d)])?;
    let gate = &mut gates[0];
    assert_eq!(gate.number_of_input_channels(), 2);
    gate.setup()?;
    let probe = Probe::new();
    let mut first = gate.next();
    probe.pending(&mut first);
    let mut writers = env.create_result_partition_writers(id.producer_id, &[d])?;
    let writer = &mut writers[0];
    writer.setup()?;
    probe.wait();
    probe.pending(&mut first);
    writer.emit_record(Bytes::from_static(b"z"), 1)?;
    writer.flush_all()?;
    probe.wait();
    let Some((source, BufferOrEvent::Buffer(buffer))) = run(first)? else {
        panic!("missing record")
    };
    assert_eq!(source, info(1));
    assert_eq!(buffer.as_slice(), b"\0\0\0\x01z");
    writer.finish()?;
    for _ in 0..2 {
        assert!(matches!(
            run(gate.next())?,
            Some((
                _,
                BufferOrEvent::Event {
                    event: NetworkEvent::EndOfPartition,
                    ..
                }
            ))
        ));
    }
    assert!(gate.is_finished());
    env.close()?;
    env.close()?;
    assert!(env.start().is_err());
    Ok(())
}

#[test]
fn update_partition_info_is_scoped_to_consumer_and_new_producer_attempt() -> Result<()> {
    let env = LocalShuffleEnvironment::default();
    env.start()?;
    let old = id();
    let replacement = ResultPartitionID {
        producer_id: attempt(),
        ..old
    };
    let consumer = attempt();
    let mut input = input(&descriptor(old));
    input.consumed_subpartitions = 1..2;
    let mut gate = env.create_input_gates(consumer, &[input])?.remove(0);
    gate.setup()?;
    let new = descriptor(replacement);
    let mut p = env
        .create_result_partition_writers(replacement.producer_id, std::slice::from_ref(&new))?
        .remove(0);
    p.setup()?;
    p.broadcast_event(NetworkEvent::EndOfData, false)?;
    assert!(!env.update_partition_info(attempt(), new.clone())?);
    assert!(gate.poll_next()?.is_none());
    assert!(env.update_partition_info(consumer, new.clone())?);
    assert_eq!(gate.channel(0).unwrap().partition_id(), replacement);
    assert!(matches!(
        run(gate.next())?,
        Some((
            _,
            BufferOrEvent::Event {
                event: NetworkEvent::EndOfData,
                ..
            }
        ))
    ));
    assert!(!env.update_partition_info(consumer, new)?);
    let mut next = gate.next();
    let probe = Probe::new();
    probe.pending(&mut next);
    env.release_partitions_locally(&[replacement]);
    probe.wait();
    assert_eq!(error_code(run(next)), ErrorCode::Network);
    assert!(p.emit_record(Bytes::new(), 0).is_err());
    Ok(())
}

#[test]
fn deployment_rejects_invalid_batches_and_close_wakes_unresolved_channels() -> Result<()> {
    assert!(LocalShuffleEnvironment::new(0).is_err());
    let env = LocalShuffleEnvironment::default();
    env.start()?;
    let partition = id();
    let d = descriptor(partition);
    let owner = partition.producer_id;
    assert!(env
        .create_result_partition_writers(attempt(), std::slice::from_ref(&d))
        .is_err());
    assert!(env
        .create_result_partition_writers(owner, &[d.clone(), d.clone()])
        .is_err());
    env.create_result_partition_writers(owner, std::slice::from_ref(&d))?;
    assert!(env
        .create_result_partition_writers(owner, std::slice::from_ref(&d))
        .is_err());
    let mut invalid = input(&d);
    invalid.consumed_subpartitions = 1..3;
    assert!(env.create_input_gates(attempt(), &[invalid]).is_err());
    let mut gate = env
        .create_input_gates(attempt(), &[input(&descriptor(id()))])?
        .remove(0);
    let mut priority = gate.priority_event_available();
    let probe = Probe::new();
    probe.pending(&mut priority);
    env.close()?;
    probe.wait();
    assert_eq!(error_code(run(priority)), ErrorCode::Network);
    assert!(env.create_result_partition_writers(owner, &[d]).is_err());
    Ok(())
}

#[test]
fn environment_injector_changes_reach_existing_writer_and_channel() -> Result<()> {
    let mut env = LocalShuffleEnvironment::default();
    env.start()?;
    let pid = id();
    let d = descriptor(pid);
    let mut p = env
        .create_result_partition_writers(pid.producer_id, std::slice::from_ref(&d))?
        .remove(0);
    let mut input = input(&d);
    input.consumed_subpartitions = 0..1;
    let mut gate = env.create_input_gates(attempt(), &[input])?.remove(0);
    gate.setup()?;
    p.setup()?;
    env.set_fault_injector(Some(Arc::new(Faults {
        send: vec![NetworkAction::Drop],
        receive: vec![NetworkAction::Duplicate],
    })));
    p.broadcast_event(NetworkEvent::EndOfData, false)?;
    assert!(gate.poll_next()?.is_none());
    p.broadcast_event(NetworkEvent::CancelCheckpoint(42), true)?;
    for _ in 0..2 {
        assert!(matches!(
            gate.poll_next()?,
            Some((
                _,
                BufferOrEvent::Event {
                    event: NetworkEvent::CancelCheckpoint(42),
                    priority: true
                }
            ))
        ));
    }
    env.set_fault_injector(None);
    p.finish()?;
    assert!(gate.poll_next()?.is_some());
    assert!(gate.is_finished());
    Ok(())
}

#[test]
fn blobs_are_job_scoped_with_flink_content_hash_and_distinct_nonces() -> Result<()> {
    let service = InMemoryBlobService::new();
    assert_eq!(service.port(), 0);
    let job = JobID::new();
    let data = Bytes::from_static(b"abc");
    let key = run(service.put_permanent(job, data.clone()))?;
    assert_eq!(
        key.hash,
        [
            0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50,
            0xc2, 0x6c, 0x9c, 0xd0, 0xd8, 0x9d
        ]
    );
    let other = run(service.put_permanent(job, data.clone()))?;
    assert_eq!(key.hash, other.hash);
    assert_ne!(key.random, other.random);
    assert_eq!(run(service.get_permanent(job, key))?, data);
    assert_eq!(
        error_code(run(service.get_permanent(JobID::new(), key))),
        ErrorCode::Io
    );
    let long = Bytes::from_static(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq");
    let long_key = run(service.put_permanent(job, long))?;
    assert_eq!(
        long_key.hash,
        [
            0x84, 0x98, 0x3e, 0x44, 0x1c, 0x3b, 0xd2, 0x6e, 0xba, 0xae, 0x4a, 0xa1, 0xf9, 0x51,
            0x29, 0xe5, 0xe5, 0x46, 0x70, 0xf1
        ]
    );
    run(service.close())?;
    run(service.close())?;
    assert_eq!(
        error_code(run(service.get_permanent(job, key))),
        ErrorCode::Cancelled
    );
    assert_eq!(
        error_code(run(service.put_permanent(job, data))),
        ErrorCode::Cancelled
    );
    Ok(())
}
