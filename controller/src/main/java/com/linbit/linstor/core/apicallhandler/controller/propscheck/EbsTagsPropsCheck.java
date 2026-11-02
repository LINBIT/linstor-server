package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.ImplementationError;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.propscon.InvalidKeyException;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Every key below "EBS/Tags/" is an EBS tag the satellite sets on the volumes, so the whitelist cannot know them.
 * This check validates them against the limits of AWS instead.
 */
@Singleton
class EbsTagsPropsCheck implements PropsCheck
{
    static final String NAMESPC_EBS_TAGS = ApiConsts.NAMESPC_EBS + "/" + ApiConsts.NAMESPC_TAGS + "/";

    private static final int MAX_TAG_KEY_LEN = 128;
    private static final int MAX_TAG_VALUE_LEN = 256;
    private static final String RESERVED_TAG_KEY_PREFIX = "aws:";

    @Inject
    EbsTagsPropsCheck()
    {
    }

    @Override
    public PropsCheckType getType()
    {
        return PropsCheckType.EBS_TAGS;
    }

    @Override
    public List<String> getWildcardNamespaces()
    {
        return Collections.singletonList(NAMESPC_EBS_TAGS);
    }

    @Override
    public boolean isAffected(PropsCheckContext ctx)
    {
        boolean affected = false;
        for (String key : ctx.changedKeys)
        {
            if (key.startsWith(NAMESPC_EBS_TAGS))
            {
                affected = true;
                break;
            }
        }
        return affected;
    }

    @Override
    public void check(PropsCheckContext ctx) throws ApiRcException
    {
        for (String key : ctx.changedKeys)
        {
            // deleted tags need no check
            @Nullable String value = key.startsWith(NAMESPC_EBS_TAGS) ? getProp(ctx, key) : null;
            if (value != null)
            {
                String tagKey = key.substring(NAMESPC_EBS_TAGS.length());
                if (tagKey.codePointCount(0, tagKey.length()) > MAX_TAG_KEY_LEN)
                {
                    throw invalidTag(
                        key,
                        "The tag key '" + tagKey + "' is longer than " + MAX_TAG_KEY_LEN + " characters."
                    );
                }
                if (tagKey.toLowerCase(Locale.ROOT).startsWith(RESERVED_TAG_KEY_PREFIX))
                {
                    throw invalidTag(
                        key,
                        "The tag key '" + tagKey + "' starts with '" + RESERVED_TAG_KEY_PREFIX +
                            "', which is reserved for AWS."
                    );
                }
                if (value.codePointCount(0, value.length()) > MAX_TAG_VALUE_LEN)
                {
                    throw invalidTag(
                        key,
                        "The value of the tag '" + tagKey + "' is longer than " + MAX_TAG_VALUE_LEN + " characters."
                    );
                }
            }
        }
    }

    private static ApiRcException invalidTag(String key, String cause)
    {
        return new ApiRcException(
            ApiCallRcImpl.entryBuilder(ApiConsts.FAIL_INVLD_PROP, "Invalid EBS tag: " + key)
                .setCause(cause)
                .setSkipErrorReport(true)
                .build()
        );
    }

    private static @Nullable String getProp(PropsCheckContext ctx, String key)
    {
        @Nullable String value;
        try
        {
            value = ctx.props.getProp(key);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        return value;
    }
}
