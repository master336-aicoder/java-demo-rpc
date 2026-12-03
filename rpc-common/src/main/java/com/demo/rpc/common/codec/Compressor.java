package com.demo.rpc.common.codec;

import com.demo.rpc.common.protocol.RpcProtocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** 压缩 SPI。RPC body 通常不大，压缩阈值应在调用侧控制，避免小包压缩反而变大。 */
public interface Compressor {

    Compressor NONE = new Compressor() {
        @Override
        public RpcProtocol.Compressor type() {
            return RpcProtocol.Compressor.NONE;
        }

        @Override
        public byte[] compress(byte[] src) {
            return src;
        }

        @Override
        public byte[] decompress(byte[] src, int originalLength) {
            return src;
        }
    };

    Compressor GZIP = new Compressor() {
        @Override
        public RpcProtocol.Compressor type() {
            return RpcProtocol.Compressor.GZIP;
        }

        @Override
        public byte[] compress(byte[] src) {
            if (src == null || src.length == 0) {
                return src;
            }
            try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
                 GZIPOutputStream gzip = new GZIPOutputStream(bos)) {
                gzip.write(src);
                gzip.finish();
                return bos.toByteArray();
            } catch (IOException e) {
                throw new IllegalStateException("gzip compress failed", e);
            }
        }

        @Override
        public byte[] decompress(byte[] src, int originalLength) {
            if (src == null || src.length == 0) {
                return src;
            }
            try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(src));
                 ByteArrayOutputStream bos = new ByteArrayOutputStream(Math.max(originalLength, 1024))) {
                byte[] buffer = new byte[4096];
                int n;
                while ((n = gzip.read(buffer)) != -1) {
                    bos.write(buffer, 0, n);
                }
                return bos.toByteArray();
            } catch (IOException e) {
                throw new IllegalStateException("gzip decompress failed", e);
            }
        }
    };

    RpcProtocol.Compressor type();

    byte[] compress(byte[] src);

    byte[] decompress(byte[] src, int originalLength);

    static Compressor of(RpcProtocol.Compressor type) {
        return switch (type) {
            case NONE -> NONE;
            case GZIP -> GZIP;
        };
    }
}
