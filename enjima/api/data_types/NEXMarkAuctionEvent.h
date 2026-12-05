//
// Created by mjasoria on 2026-12-03.
//

#ifndef ENJIMA_NEXMARK_AUCTION_EVENT_H
#define ENJIMA_NEXMARK_AUCTION_EVENT_H

#include <cstdint>

#include "spdlog/spdlog.h"

namespace enjima::api::data_types {
    class NEXMarkAuctionEvent {
    public:
        NEXMarkAuctionEvent()
            : auctionId_(0), initialBid_(0), reserve_(0), sellerId_(0), timestamp_(0), expires_(0), category_(0)
        {
        }

        NEXMarkAuctionEvent(const std::uint32_t auctionId, const std::uint32_t initialBid, const std::uint32_t reserve,
                const std::uint32_t sellerId, const std::uint64_t timestamp, const std::uint64_t expires,
                const std::uint32_t category)
            : auctionId_(auctionId), initialBid_(initialBid), reserve_(reserve), sellerId_(sellerId),
              timestamp_(timestamp), expires_(expires), category_(category)
        {
        }

        void SetTimestamp(const std::uint64_t timestamp)
        {
            timestamp_ = timestamp;
        }

        void SetAuctionIdAndSellerId(const std::uint32_t auctionId, const std::uint32_t sellerId)
        {
            auctionId_ = auctionId;
            sellerId_ = sellerId;
        }

        [[nodiscard]] std::uint32_t GetAuctionId() const
        {
            return auctionId_;
        }

        [[nodiscard]] std::uint32_t GetSellerId() const
        {
            return sellerId_;
        }

        [[nodiscard]] std::uint32_t GetReserve() const
        {
            return reserve_;
        }

        [[nodiscard]] std::uint64_t GetTimestamp() const
        {
            return timestamp_;
        }

        [[nodiscard]] std::uint32_t GetInitialBid() const
        {
            return initialBid_;
        }

        [[nodiscard]] std::uint64_t GetExpires() const
        {
            return expires_;
        }

        [[nodiscard]] std::uint32_t GetCategory() const
        {
            return category_;
        }

    private:
        // id of the auction
        std::uint32_t auctionId_;

        // Initial bid price, in cents
        std::uint32_t initialBid_;

        // reserve price of the auction, in cents
        std::uint32_t reserve_;

        // id of the person selling in the auction
        std::uint32_t sellerId_;

        // instant at which this auction was created, in milliseconds since epoch
        // NOTE: This may be earlier than the system's event time
        std::uint64_t timestamp_;

        // When does the auction expire, in milliseconds since epoch?
        // Bids at or after this time are supposed to be invalid
        std::uint64_t expires_;

        // ID of the category the auction is listed under
        std::uint32_t category_;
    };
}// namespace enjima::api::data_types

template<>
struct fmt::formatter<enjima::api::data_types::NEXMarkAuctionEvent> : formatter<string_view> {
    template<typename FormatContext>
    auto format(const enjima::api::data_types::NEXMarkAuctionEvent& auctionEvent, FormatContext& ctx)
    {
        std::string desc = "{auction_id: " + std::to_string(auctionEvent.GetAuctionId()) +
                           ", initial_bid: " + std::to_string(auctionEvent.GetInitialBid()) +
                           ", reserve: " + std::to_string(auctionEvent.GetReserve()) +
                           ", seller_id: " + std::to_string(auctionEvent.GetSellerId()) +
                           ", timestamp: " + std::to_string(auctionEvent.GetTimestamp()) +
                           ", expires: " + std::to_string(auctionEvent.GetExpires()) +
                           ", category: " + std::to_string(auctionEvent.GetCategory()) + "}";

        return fmt::format_to(ctx.out(), desc);
    }
};

#endif//ENJIMA_NEXMARK_AUCTION_EVENT_H
