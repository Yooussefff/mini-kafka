package com.minikafka.broker.network;

import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.RequestFrame;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;

public class RequestDecoder extends ByteToMessageDecoder {

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        ByteBuffer view = in.nioBuffer();
        Optional<RequestFrame> frame = FrameCodec.decodeRequest(view);
        if (frame.isPresent()) {
            in.skipBytes(view.position());
            out.add(frame.get());
        }
    }
}