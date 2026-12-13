package com.minikafka.broker.network;

import com.minikafka.common.protocol.FrameCodec;
import com.minikafka.common.protocol.ResponseFrame;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class ResponseEncoder extends MessageToByteEncoder<ResponseFrame> {

    @Override
    protected void encode(ChannelHandlerContext ctx, ResponseFrame response, ByteBuf out) {
        out.writeBytes(FrameCodec.encodeResponse(response));
    }
}